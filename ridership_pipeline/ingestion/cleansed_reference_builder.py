"""Silver reference tables: clients, routes, stops, vehicle history and Finance's closed invoices.

Built from bronze, never from the files, and driven by each reference source's definition
in pipeline_config.yml. For every source silver takes the current version of each file
(its latest content in bronze), then trims, casts and checks it:
  fields present    every contract field is in the file's header
  values castable   every non-empty value casts to its configured type
  unique keys       a duplicated key would multiply every event joined to it
  checks            the configured row rules
  file prefixes     every client of a source that names clients by file name has a prefix
All of them fail the run before anything is written, so a bad file leaves the previous
silver tables in place. history: snapshot sources become type-2 history (one row per key
per version, valid_from <= service_date < valid_to), so occupancy uses the capacity that
applied on the day (bus 104 went from 30 to 24 seats).

Each reference source has its own job and builds only its own table. Nothing is rebuilt
when none of its files changed and its definition is the same as at the last build: a hash
of both is kept in audit.pipeline_state (silver_reference_state_<source>). Both "what changed" and
"which rows are current" are answered from the small reference_file_versions log, and the
raw tables are read only for the current versions (data skipping on _ingested_at), so the
cost does not grow with the history kept in raw.
"""
import dataclasses
import datetime as dt
import hashlib
import json
import logging
from typing import List, Tuple
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition

logger = logging.getLogger(__name__)


class CleansedReferenceBuilder:
    HISTORY_OPEN_START = dt.date(1900, 1, 1)
    HISTORY_OPEN_END = dt.date(9999, 12, 31)
    REFERENCE_STATE_WATERMARK_PREFIX = "silver_reference_state_"

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the transformation to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def build_reference_table(self, source_name: str) -> None:
        """Check the current version of one reference source's files, then rebuild its cleansed table.

        Skipped when its files, its definition and (for clients) the client file prefixes are
        unchanged since the last build and the table exists. A dimension that changed records
        which clients changed, and from which date, in audit.reference_changes, so the
        transformation rebuilds only those dates.

        Raises:
            ValueError: if source_name is not a configured reference source.
            PipelineError: if a required source has no file in raw, a check fails (nothing is
                written then), or the table cannot be written.
        """
        source = self.settings.source(source_name)
        if source.type != "reference":
            raise ValueError(f"Source '{source_name}' is a {source.type} source; it is cleansed by its event step")
        raw_table = self.settings.table_name("raw", source.raw_schema, source.raw_table_name)
        cleansed_table = self.settings.table_name("cleansed", source.cleansed_schema, source.cleansed_table_name)
        quality_log = QualityCheckRecorder(self.spark, self.settings, "cleansed", source.name)
        if not self.table_store.table_exists(raw_table):
            if source.required:
                raise PipelineError(
                    f"No {source.name} file has been ingested ({source.path}/{source.file_pattern})",
                    step_name=f"cleansed_{source.name}",
                    suggested_action=f"deliver {source.path}/{source.file_pattern}; its job then runs")
            logger.info("Cleansed %s skipped: no %s file yet (optional source)", source.name, source.file_pattern)
            return

        versions_table = self.settings.table_name("curated", "audit", "reference_file_versions")
        newest_version_first = Window.partitionBy("source_file").orderBy(F.col("ingested_at").desc())
        current_versions = (self.spark.table(versions_table).where(F.col("source_name") == source.name)
                            .withColumn("version_rank", F.row_number().over(newest_version_first))
                            .where("version_rank = 1").collect())
        source_state = json.dumps({
            "definition": dataclasses.asdict(source),
            "client_file_prefixes": {event_source.name: event_source.client_from_file_prefix
                                     for event_source in self.settings.sources_of_type("event")}
            if source.name == "clients" else {},
            "latest_load_time": max((str(version["ingested_at"]) for version in current_versions), default="")},
            sort_keys=True, default=str)
        source_state_hash = hashlib.sha256(source_state.encode()).hexdigest()
        state_watermark = self.REFERENCE_STATE_WATERMARK_PREFIX + source.name
        if self.table_store.table_exists(cleansed_table) and source_state_hash == self.table_store.read_watermark(
                state_watermark):
            quality_log.record_check(f"{source.name}_unchanged", "info", 0, "no new file version: table not rebuilt")
            quality_log.save_and_stop_on_failure()
            return

        silver_rows = self.check_and_type_current_version(
            source, [(version["source_file"], version["file_hash"], version["ingested_at"]) for version in current_versions],
            quality_log)
        quality_log.save_and_stop_on_failure()
        if source.history == "snapshot":
            silver_rows = self.build_snapshot_history(source, silver_rows)
            key_count = silver_rows.select(*source.history_key_columns).distinct().count()
            quality_log.record_check(f"{source.name}_keys_with_history", "info", silver_rows.count() - key_count,
                                     "extra versions: a real change, kept as history")
        for column, expression in source.derived_columns.items():
            silver_rows = silver_rows.withColumn(column, F.expr(expression))
        if (source.rebuild_curated_on_change and "client_code" in silver_rows.columns
                and self.table_store.table_exists(cleansed_table)):
            # Which clients changed, and from which date, so gold rebuilds only those dates.
            # History rows carry their own dates; any other change applies to every date (NULL).
            previous_rows = self.spark.table(cleansed_table)
            compared_columns = [column for column in silver_rows.columns if column in previous_rows.columns]
            changed_rows = (silver_rows.select(*compared_columns).exceptAll(previous_rows.select(*compared_columns))
                            .unionByName(previous_rows.select(*compared_columns)
                                         .exceptAll(silver_rows.select(*compared_columns))))
            changed_from_date = F.min("valid_from") if "valid_from" in compared_columns else F.lit(None)
            changed_clients = (changed_rows.groupBy("client_code")
                               .agg(changed_from_date.cast("date").alias("changed_from_date"))
                               .select(F.lit(source.name).alias("source_name"), "client_code", "changed_from_date",
                                       F.current_timestamp().alias("changed_at")))
            changed_clients.write.format("delta").mode("append").saveAsTable(
                self.settings.table_name("curated", "audit", "reference_changes"))
        self.table_store.overwrite_table(silver_rows, cleansed_table)
        self.table_store.save_watermark(state_watermark, source_state_hash)
        quality_log.save_and_stop_on_failure()

    def check_and_type_current_version(self, source: SourceDefinition, current_versions: List[Tuple],
                                       quality_log: QualityCheckRecorder) -> DataFrame:
        """The current version of each of the source's files: trimmed, typed and checked.

        Args:
            source: the reference source.
            current_versions: (file path, file hash, load time) of each file's latest version, from
                the reference_file_versions log. Raw rows are matched to them by hash and load time.
            quality_log: where checks are recorded (the caller saves it and stops on failure).
                For the clients source it also checks every client file prefix of the event sources.

        Returns the source's columns (plus snapshot_date for a history source). File names in the
        check messages come from the log; neither raw nor cleansed rows store them.
        """
        raw_rows = self.spark.table(self.settings.table_name("raw", source.raw_schema, source.raw_table_name))
        # File names, and the date in them, come from the version log: raw rows carry only the hash.
        file_names_by_hash = {}
        for file_path, file_hash, _ in current_versions:
            file_names_by_hash.setdefault(file_hash, []).append(file_path.rsplit("/", 1)[-1])
        current_version_keys = self.spark.createDataFrame(
            [(file_hash, ingested_at) for _, file_hash, ingested_at in current_versions],
            "current_file_hash string, current_ingested_at timestamp")
        # The isin filter lets Delta skip every file of older versions; the join keeps each file's own version.
        current_version_rows = (raw_rows
                                .where(F.col("_ingested_at").isin([version[2] for version in current_versions]))
                                .join(F.broadcast(current_version_keys),
                                      (F.col("_file_hash") == F.col("current_file_hash"))
                                      & (F.col("_ingested_at") == F.col("current_ingested_at")), "left_semi"))

        # A required column with no value in a file version is missing from that file (or sent empty).
        present_fields = [field for field in source.fields if field in current_version_rows.columns]
        files_missing_fields = []
        for row in current_version_rows.groupBy("_file_hash").agg(
                *[F.count(F.col(f"`{field}`")).alias(field) for field in present_fields]).collect():
            missing_fields = [field for field in source.fields if field not in present_fields or not row[field]]
            if missing_fields:
                files_missing_fields.append(f"{'/'.join(file_names_by_hash[row['_file_hash']])} "
                                            f"({','.join(missing_fields)})")
        quality_log.record_check(f"{source.name}_fields_present", "fail", len(files_missing_fields),
                                 f"missing or empty: {'; '.join(sorted(files_missing_fields)) or 'none'}")

        delivered_columns = source.fields + source.optional_fields
        for column in delivered_columns:
            if column not in current_version_rows.columns:
                current_version_rows = current_version_rows.withColumn(column, F.lit(None).cast("string"))
        trimmed_rows = current_version_rows.select(
            *[F.expr(f"nullif(trim(`{column}`), '')").alias(column) for column in delivered_columns],
            "_file_hash", "_ingested_at")
        typed_rows = trimmed_rows.select(
            *[F.expr(f"try_cast(`{column}` AS {source.types[column]})").alias(column) if column in source.types
              else F.col(column) for column in delivered_columns],
            *[F.col(column).alias(f"text_{column}") for column in source.types], "_file_hash", "_ingested_at")
        uncastable_columns = sorted(f"{column} ({column_type})" for column, column_type in source.types.items()
                                    if typed_rows.where(F.col(f"text_{column}").isNotNull()
                                                        & F.col(column).isNull()).limit(1).count())
        quality_log.record_check(f"{source.name}_values_castable", "fail", len(uncastable_columns),
                                 f"columns with a value that does not cast: {', '.join(uncastable_columns) or 'none'}")
        typed_rows = typed_rows.drop(*[f"text_{column}" for column in source.types])

        if source.history == "snapshot":
            # Each file version's date comes from its name in the log. Files with the same content
            # share one copy of the rows, which is repeated here once per file date.
            file_dates = self.spark.createDataFrame(
                [(file_hash, ingested_at, file_path.rsplit("/", 1)[-1]) for file_path, file_hash, ingested_at
                 in current_versions], "_file_hash string, _ingested_at timestamp, file_name string") \
                .withColumn(SourceDefinition.SNAPSHOT_DATE_COLUMN,
                            F.to_date(F.regexp_extract("file_name", r"(\d{4}-\d{2}-\d{2})", 1)))
            files_without_date = sorted(row["file_name"] for row in file_dates.where(
                F.col(SourceDefinition.SNAPSHOT_DATE_COLUMN).isNull()).collect())
            typed_rows = typed_rows.join(F.broadcast(file_dates.drop("file_name")), ["_file_hash", "_ingested_at"])
            quality_log.record_check(f"{source.name}_snapshot_date_in_file_name", "fail", len(files_without_date),
                                     f"no YYYY-MM-DD in {', '.join(files_without_date) or 'none'}: "
                                     f"rename them like {source.file_pattern.replace('*', 'YYYY-MM-DD')}")
        typed_rows = typed_rows.drop("_file_hash", "_ingested_at")

        for key_columns in source.unique_keys:
            duplicated_keys = typed_rows.groupBy(*key_columns).count().where("count > 1").collect()
            examples = ", ".join("/".join(str(row[column]) for column in key_columns) for row in duplicated_keys[:5])
            named_columns = [column for column in key_columns if column != "client_code"] or list(key_columns)
            quality_log.record_check(f"unique_{source.name}_{'_'.join(named_columns)}", "fail", len(duplicated_keys),
                                     f"duplicated ({', '.join(key_columns)}): {examples or 'none'}; "
                                     f"a duplicate would multiply every event joined to it")
        for rule_name, condition in source.checks.items():
            quality_log.record_check(f"{source.name}_{rule_name}", "fail",
                                     typed_rows.where(f"NOT ({condition})").count(), f"rows failing: {condition}")

        if source.name == "clients":
            for event_source in self.settings.sources_of_type("event"):
                if not event_source.client_from_file_prefix:
                    continue
                source_clients = {row.client_code for row in typed_rows.where(
                    F.col("source_system") == event_source.name).select("client_code").collect()}
                clients_without_prefix = sorted(source_clients - set(event_source.client_from_file_prefix.values()))
                prefixes_of_unknown_clients = sorted(f"{prefix}->{client_code}" for prefix, client_code
                                                     in event_source.client_from_file_prefix.items()
                                                     if client_code not in source_clients)
                quality_log.record_check(f"{event_source.name}_clients_have_file_prefix", "fail",
                                         len(clients_without_prefix),
                                         f"no file prefix for {','.join(clients_without_prefix) or 'none'}: add one "
                                         f"to sources.{event_source.name}.client_from_file_prefix in "
                                         f"pipeline_config.yml")
                quality_log.record_check(f"{event_source.name}_file_prefixes_name_known_clients", "fail",
                                         len(prefixes_of_unknown_clients),
                                         f"{','.join(prefixes_of_unknown_clients) or 'none'}: not a "
                                         f"{event_source.name} client in clients.csv")
        return typed_rows

    def build_snapshot_history(self, source: SourceDefinition, snapshots: DataFrame) -> DataFrame:
        """Turn dated snapshots (one row per key per snapshot_date) into type-2 history rows.

        A new version starts whenever an attribute changes. The first version is valid from
        1900-01-01 so events before the first snapshot still find it. A key that disappears
        from later snapshots stays valid until the next snapshot after it was last seen.

        Raises:
            PipelineError: if there are no snapshots.
        """
        key_columns = list(source.history_key_columns)
        attribute_columns = [column for column in source.fields + source.optional_fields if column not in key_columns]
        snapshot_dates = sorted(row[0] for row in snapshots.select("snapshot_date").distinct().collect())
        if not snapshot_dates:
            raise PipelineError(f"No {source.name} snapshot rows: its history cannot be built",
                                step_name=f"cleansed_{source.name}",
                                suggested_action=f"deliver at least one {source.path}/{source.file_pattern}")
        first_snapshot_date, last_snapshot_date = snapshot_dates[0], snapshot_dates[-1]
        next_snapshot_date = F.create_map(*[
            value for position, snapshot_date in enumerate(snapshot_dates)
            for value in (F.lit(snapshot_date),
                          F.lit(snapshot_dates[position + 1] if position + 1 < len(snapshot_dates) else None))])

        per_key = Window.partitionBy(*key_columns)
        per_key_by_date = per_key.orderBy("snapshot_date")
        attribute_fingerprint = F.sha2(F.concat_ws("|", *[
            F.coalesce(F.col(attribute).cast("string"), F.lit("")) for attribute in attribute_columns]), 256)
        snapshots_with_fingerprint = (snapshots
                                      .withColumn("fingerprint", attribute_fingerprint)
                                      .withColumn("previous_fingerprint", F.lag("fingerprint").over(per_key_by_date))
                                      .withColumn("last_seen_date", F.max("snapshot_date").over(per_key)))
        version_starts = snapshots_with_fingerprint.where(
            F.col("previous_fingerprint").isNull() | (F.col("fingerprint") != F.col("previous_fingerprint")))

        is_first_version_from_first_snapshot = ((F.col("snapshot_date") == F.lit(first_snapshot_date))
                                                & F.lag("snapshot_date").over(per_key_by_date).isNull())
        end_when_no_later_version = (F.when(F.col("last_seen_date") == F.lit(last_snapshot_date),
                                            F.lit(self.HISTORY_OPEN_END))
                                     .otherwise(next_snapshot_date[F.col("last_seen_date")]))
        history_rows = (version_starts
                        .withColumn("valid_from", F.when(is_first_version_from_first_snapshot,
                                                         F.lit(self.HISTORY_OPEN_START))
                                    .otherwise(F.col("snapshot_date")))
                        .withColumn("valid_to", F.coalesce(F.lead("snapshot_date").over(per_key_by_date),
                                                           end_when_no_later_version))
                        .withColumn("is_current", F.col("valid_to") == F.lit(self.HISTORY_OPEN_END)))
        return history_rows.select(*key_columns, *attribute_columns, "valid_from", "valid_to", "is_current",
                                   F.col("snapshot_date").alias("source_snapshot_date"))
