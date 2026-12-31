"""Every write the pipeline makes to Delta tables, plus the watermarks that keep runs incremental.

All writes are idempotent, so any step can be re-run safely:
  upsert_changed_rows       MERGE on a key; inserts new keys, updates only rows whose content
                            changed; a target filter limits the MERGE to the files that can match
  replace_rows_with_values  atomically replaces the rows of some dates or months (replaceWhere)
  overwrite_table           full rebuild of a small table
Large tables are created with liquid clustering on Unity Catalog (a cleansed table's
cluster_by, or a curated table's entry in curated_cluster_by, both in pipeline_config.yml), so a MERGE or
replace that names service dates reads only those files; predictive optimization keeps
them compacted.
A failed write raises PipelineError naming the table; Delta's atomic commits mean a failed
write leaves the table exactly as it was.
"""
import logging
import os
import re
import shutil
from typing import Dict, Iterable, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings

logger = logging.getLogger(__name__)


class DeltaTableStore:
    # How a watermark time is stored. Formatted inside Spark: collecting a timestamp converts it
    # to the driver's local time zone, which would shift the watermark and reprocess rows.
    WATERMARK_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the store to one Spark session and one deployment's table names."""
        self.spark = spark
        self.settings = settings
        self.pipeline_state_table = settings.table_name("curated", "audit", "pipeline_state")

    def check_platform_objects_and_create_audit_tables(self) -> None:
        """Check every schema (and, on Unity Catalog, the landing volume) exists, then create the audit
        tables. Safe to re-run.

        The pipeline creates only tables: catalogs, schemas, the volume and grants belong to a
        platform persona (PlatformSetupStatements lists them). A missing object stops the run
        with the statements that create it.

        Raises:
            PipelineError: if a schema or the landing volume is missing, or an audit table cannot be created.
        """
        missing_objects = [self.settings.schema_name(layer, schema) for layer, schema in self.settings.all_schemas()
                           if not self.spark.catalog.databaseExists(self.settings.schema_name(layer, schema))]
        landing_schema = self.settings.schema_name("raw", "landing")
        if (self.settings.uses_unity_catalog and landing_schema not in missing_objects
                and self.spark.sql(f"SHOW VOLUMES IN {landing_schema} LIKE 'files'").count() == 0):
            missing_objects.append(f"{landing_schema}.files (volume)")
        if missing_objects:
            raise PipelineError(
                f"Platform objects do not exist: {', '.join(missing_objects)}. The pipeline creates only tables",
                suggested_action=f"a platform admin runs the statements from: python pipeline_cli.py platform-sql "
                                 f"--environment {self.settings.environment} "
                                 f"--pipeline-principal <the jobs' principal>")
        try:
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.settings.table_name('curated', 'audit', 'dq_results')} (
                  run_id STRING, checked_at TIMESTAMP, layer STRING, source STRING, check_name STRING,
                  severity STRING, status STRING, row_count BIGINT, details STRING
                ) USING DELTA""")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.pipeline_state_table} (
                  state_key STRING, state_value STRING, updated_at TIMESTAMP
                ) USING DELTA""")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.settings.table_name('curated', 'audit', 'reference_file_versions')} (
                  source_name STRING, source_file STRING, file_hash STRING, ingested_at TIMESTAMP
                ) USING DELTA""")
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.settings.table_name('curated', 'audit', 'reference_changes')} (
                  source_name STRING, client_code STRING, changed_from_date DATE, changed_at TIMESTAMP
                ) USING DELTA""")
            if self.settings.uses_unity_catalog:
                # Every ingestion job saves its own watermark rows here, often at the same time.
                # Deletion vectors give row-level concurrency on Databricks, so MERGEs into
                # different state_key rows do not conflict (set explicitly, not left to a
                # workspace default; ALTER also covers a table created before this setting).
                self.spark.sql(f"ALTER TABLE {self.pipeline_state_table} "
                               f"SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        except Exception as error:
            audit_tables = [self.pipeline_state_table] + [self.settings.table_name("curated", "audit", table) for table in
                                                         ("dq_results", "reference_file_versions", "reference_changes")]
            if all(self.table_exists(table) for table in audit_tables):
                logger.info("Audit tables were created by a job running at the same time: %s", error)
                return
            raise PipelineError(f"Could not create the audit tables: {error}",
                                suggested_action="check the pipeline principal has CREATE TABLE on the audit "
                                                 "schema") from error
        logger.info("Platform objects present; audit tables ready for environment %s",
                    self.settings.environment)

    def drop_pipeline_tables(self) -> None:
        """Drop every table the pipeline wrote, and its Auto Loader checkpoints. Schemas, catalogs and
        the landing volume stay: they belong to the platform persona.

        Raises:
            PipelineError: if a table cannot be dropped; tables dropped before it stay dropped.
        """
        for layer, schema in self.settings.all_schemas():
            schema_name = self.settings.schema_name(layer, schema)
            if not self.spark.catalog.databaseExists(schema_name):
                continue
            for table_row in self.spark.sql(f"SHOW TABLES IN {schema_name}").collect():
                if table_row["isTemporary"]:
                    continue
                table_name = f"{schema_name}.{table_row['tableName']}"
                try:
                    self.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
                    logger.info("Dropped table %s", table_name)
                except Exception as error:
                    raise PipelineError(f"Could not drop table {table_name}: {error}",
                                        suggested_action="check the pipeline principal owns the table, "
                                                         "then run teardown again") from error
        checkpoint_root = self.settings.data_path("_checkpoints")
        if os.path.isdir(checkpoint_root):
            shutil.rmtree(checkpoint_root)
            logger.info("Removed Auto Loader checkpoints in %s", checkpoint_root)

    def table_exists(self, table_name: str) -> bool:
        """True if the table exists in the catalog."""
        return self.spark.catalog.tableExists(table_name)

    def require_tables(self, tables_and_producing_steps: Dict[str, str], step_name: str) -> None:
        """Stop before any work if an input table is missing, and say which step creates it.

        Args:
            tables_and_producing_steps: full table name -> the step that writes it.
            step_name: the step that needs the tables.

        Raises:
            PipelineError: listing every missing table and the step to run first.
        """
        missing_tables = [f"{table} (written by step '{producing_step}')"
                          for table, producing_step in tables_and_producing_steps.items()
                          if not self.table_exists(table)]
        if missing_tables:
            raise PipelineError("Input tables do not exist: " + ", ".join(missing_tables), step_name=step_name,
                                suggested_action="run the listed steps first, or the full run")

    def read_watermark(self, watermark_name: str) -> Optional[str]:
        """Return the stored watermark value, or None if this watermark was never saved.

        Raises:
            PipelineError: if audit.pipeline_state does not exist (no pipeline step has run yet).
        """
        self.require_tables({self.pipeline_state_table: "any pipeline step"}, step_name=f"read watermark {watermark_name}")
        matching_rows = (self.spark.table(self.pipeline_state_table)
                         .where(F.col("state_key") == watermark_name).select("state_value").collect())
        return matching_rows[0][0] if matching_rows else None

    def read_rows_loaded_after_watermark(self, table_name: str, watermark_name: str) -> Tuple[DataFrame, Optional[str]]:
        """Rows of a raw table loaded after the watermark, and the newest load time among them (None: nothing new).

        The time is formatted inside Spark (WATERMARK_TIME_FORMAT).

        Raises:
            PipelineError: if audit.pipeline_state does not exist (no pipeline step has run yet).
        """
        last_processed_load_time = self.read_watermark(watermark_name)
        new_rows = self.spark.table(table_name)
        if last_processed_load_time:
            new_rows = new_rows.where(F.col("_ingested_at") > F.to_timestamp(F.lit(last_processed_load_time)))
        newest_load_time = new_rows.agg(
            F.date_format(F.max("_ingested_at"), self.WATERMARK_TIME_FORMAT)).collect()[0][0]
        return new_rows, newest_load_time

    def save_watermark(self, watermark_name: str, watermark_value: str) -> None:
        """Insert or update one watermark in audit.pipeline_state.

        Raises:
            PipelineError: if the MERGE into audit.pipeline_state fails.
        """
        self.spark.createDataFrame([(watermark_name, watermark_value)], "state_key string, state_value string") \
            .createOrReplaceTempView("new_watermark")
        try:
            self.spark.sql(f"""
                MERGE INTO {self.pipeline_state_table} AS target
                USING new_watermark AS source ON target.state_key = source.state_key
                WHEN MATCHED THEN UPDATE SET state_value = source.state_value, updated_at = current_timestamp()
                WHEN NOT MATCHED THEN INSERT (state_key, state_value, updated_at)
                  VALUES (source.state_key, source.state_value, current_timestamp())""")
        except Exception as error:
            raise PipelineError(f"Could not save watermark '{watermark_name}' = '{watermark_value}': {error}",
                                suggested_action="re-run the step; the data written before it is idempotent") from error

    def overwrite_table(self, dataframe: DataFrame, table_name: str) -> None:
        """Replace the whole table (and its schema) with the DataFrame.

        Raises:
            PipelineError: if the write fails; the table keeps its previous version.
        """
        try:
            dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(table_name)
        except Exception as error:
            raise PipelineError(f"Could not overwrite {table_name}: {error}",
                                suggested_action="the table is unchanged; fix the cause and re-run") from error

    def upsert_changed_rows(self, dataframe: DataFrame, table_name: str, key_columns: Iterable[str],
                            change_detection_column: Optional[str] = None,
                            columns_never_updated: Iterable[str] = (), target_filter: Optional[str] = None,
                            cluster_by: Iterable[str] = ()) -> None:
        """MERGE on key_columns. New keys are inserted.

        Existing keys are updated only when change_detection_column differs, so re-sending
        the same rows changes nothing. Without a change_detection_column, existing rows are
        never updated (insert-only). columns_never_updated keep their first stored value
        (for example first_arrival_date). The input must already be unique on key_columns.
        target_filter, a condition on target columns such as "target.service_date IN (...)",
        limits which existing rows (and files) the MERGE reads: on a large table the MERGE
        then costs what the batch touches, not the whole table. cluster_by: liquid clustering
        columns for a table this call creates.

        Raises:
            ValueError: if a key, change or never-updated column is not in the DataFrame.
            PipelineError: if the MERGE fails, for example because the input has duplicate keys.
        """
        key_columns = list(key_columns)
        columns_never_updated = set(columns_never_updated)
        named_columns = set(key_columns) | columns_never_updated | (
            {change_detection_column} if change_detection_column else set())
        unknown_columns = sorted(named_columns - set(dataframe.columns))
        if unknown_columns:
            raise ValueError(f"MERGE into {table_name}: columns {unknown_columns} are not in the input")

        try:
            if not self.table_exists(table_name):
                dataframe.limit(0).write.format("delta").saveAsTable(table_name)
                self.cluster_new_table(table_name, cluster_by)
            source_view = "merge_source_" + table_name.replace(".", "_")
            dataframe.createOrReplaceTempView(source_view)

            match_condition = " AND ".join(f"target.{key} <=> source.{key}" for key in key_columns)
            if target_filter:
                match_condition += f" AND ({target_filter})"
            updatable_columns = [column for column in dataframe.columns
                                 if column not in key_columns and column not in columns_never_updated]
            update_assignments = ", ".join(f"target.{column} = source.{column}" for column in updatable_columns)
            insert_columns = ", ".join(dataframe.columns)
            insert_values = ", ".join(f"source.{column}" for column in dataframe.columns)
            update_clause = ""
            if change_detection_column:
                update_clause = (f"WHEN MATCHED AND NOT (target.{change_detection_column} <=> "
                                 f"source.{change_detection_column}) THEN UPDATE SET {update_assignments}")
            self.spark.sql(f"""
                MERGE INTO {table_name} AS target USING {source_view} AS source ON {match_condition}
                {update_clause}
                WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})""")
        except Exception as error:
            raise PipelineError(
                f"MERGE into {table_name} on {key_columns} failed: {error}",
                suggested_action="if the error mentions multiple source rows matching, the input was not "
                                 "deduplicated on the key; the table is unchanged") from error

    def replace_rows_with_values(self, dataframe: DataFrame, table_name: str, column_name: str,
                                 values: List[str]) -> None:
        """Atomically replace the rows whose column_name is one of values (dates or months); other rows
        are untouched. The input must hold only rows with those values.

        Raises:
            ValueError: if a value is not YYYY-MM-DD or YYYY-MM (values are written into the condition).
            PipelineError: if the write fails; the table keeps its previous version.
        """
        if not values:
            return
        badly_formatted_values = [value for value in values
                                  if not re.fullmatch(r"\d{4}-\d{2}(-\d{2})?", str(value))]
        if badly_formatted_values:
            raise ValueError(f"{column_name} values must be YYYY-MM-DD or YYYY-MM, got {badly_formatted_values}")
        try:
            if not self.table_exists(table_name):
                dataframe.write.format("delta").saveAsTable(table_name)
                self.cluster_new_table(table_name)
                return
            value_list = ", ".join(f"'{value}'" for value in values)
            (dataframe.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"{column_name} IN ({value_list})").saveAsTable(table_name))
        except Exception as error:
            raise PipelineError(f"Could not replace {len(values)} {column_name} values in {table_name}: {error}",
                                suggested_action="the table is unchanged; fix the cause and re-run") from error

    def read_tables_as_one(self, table_names: Iterable[str]) -> Optional[DataFrame]:
        """The rows of every table that exists, combined by column name (None if none exists yet).

        Curated uses it to combine the feeds' cleansed tables: no view, each feed's table stays its own.
        """
        existing_tables = [self.spark.table(table_name) for table_name in table_names if self.table_exists(table_name)]
        if not existing_tables:
            return None
        combined_rows = existing_tables[0]
        for table_rows in existing_tables[1:]:
            combined_rows = combined_rows.unionByName(table_rows, allowMissingColumns=True)
        return combined_rows

    def cluster_new_table(self, table_name: str, clustering_columns: Iterable[str] = ()) -> None:
        """Turn on liquid clustering for a large table just created (Unity Catalog only; a no-op in the unit tests).

        Uses clustering_columns, or else the table's entry in curated_cluster_by in pipeline_config.yml.
        """
        clustering_columns = tuple(clustering_columns) or tuple(
            self.settings.CONFIG["curated_cluster_by"].get(table_name.rsplit(".", 1)[-1], ()))
        if clustering_columns and self.settings.uses_unity_catalog:
            self.spark.sql(f"ALTER TABLE {table_name} CLUSTER BY ({', '.join(clustering_columns)})")
            logger.info("Liquid clustering on %s by %s", table_name, ", ".join(clustering_columns))
