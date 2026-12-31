"""Builds the cleansed table of an event feed that is not a stop event (badge taps), driven only by its config.

The feed's cleansing block in pipeline_config.yml says everything; nothing here names a feed:
  types               raw field -> type, cast safely (text that does not cast -> null)
  timestamp           the raw time field, its zone and the column it becomes (as: tap_ts_utc);
                      service_date is its date in the client's time zone
  deduplicate         keys applied in order, each with the check that counts what it removed; the
                      last key is the table's MERGE key, so a re-sent row is stored once
  keep_columns        the columns of the cleansed table
  consistency_checks  a column that should not change for one key (a badge's affiliation),
                      counted for the keys in this batch only
Incremental like the stop events: the cleansed step hands over only the raw rows loaded after
the feed's watermark, and the MERGE is limited to the batch's service dates.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder


class DeduplicatedEventTableBuilder:
    def __init__(self, spark: SparkSession, settings: PipelineSettings, source: SourceDefinition):
        """Bind the builder to one feed's config."""
        self.spark = spark
        self.settings = settings
        self.source = source
        self.cleansing = source.cleansing
        self.table_store = DeltaTableStore(spark, settings)

    def build_cleansed_table(self, new_raw_rows: DataFrame, quality_log: QualityCheckRecorder, watermark_name: str,
                             newest_load_time: str) -> int:
        """Add this batch's raw rows (already read past the watermark and contract-checked by the
        cleansed step) to the feed's cleansed table, then move the watermark; return the rows kept.

        Raises:
            PipelineError: if a fail-severity check fails or the table cannot be written.
        """
        source = self.source
        cleansed_table = self.settings.table_name("cleansed", source.cleansed_schema, source.cleansed_table_name)
        timestamp_settings = self.cleansing["timestamp"]
        new_rows = new_raw_rows.select(*[F.trim(F.col(field)).alias(field) for field in source.fields], "_arrival_date")
        for column, column_type in self.cleansing.get("types", {}).items():
            new_rows = new_rows.withColumn(column, F.expr(f"try_cast({column} AS {column_type})"))
        parsed = (F.try_to_timestamp(timestamp_settings["column"], F.lit(timestamp_settings["format"]))
                  if timestamp_settings.get("format")
                  else F.expr(f"try_cast({timestamp_settings['column']} AS TIMESTAMP)"))
        local_time = (F.from_utc_timestamp(timestamp_settings["as"], F.col("timezone"))
                      if timestamp_settings["zone"] == "utc" else F.col(timestamp_settings["as"]))
        client_timezones = self.spark.table(self.settings.table_name("cleansed", "reference", "dim_client")) \
            .select("client_code", "timezone")
        new_rows = (new_rows.withColumn(timestamp_settings["as"], parsed)
                    .join(client_timezones, "client_code", "left")
                    .withColumn("service_date", F.to_date(local_time))
                    .cache())
        try:
            unique_rows, row_count = new_rows, new_rows.count()
            for step in self.cleansing["deduplicate"]:
                unique_rows = unique_rows.dropDuplicates(list(step["key"]))
                unique_count = unique_rows.count()
                quality_log.record_check(step["check"], "warn", row_count - unique_count, step.get("details", ""))
                row_count = unique_count
            unique_rows = unique_rows.select(*self.cleansing["keep_columns"])

            batch_service_dates = sorted(str(row[0]) for row in unique_rows.select("service_date")
                                         .where("service_date IS NOT NULL").distinct().collect())
            self.table_store.upsert_changed_rows(
                unique_rows, cleansed_table, list(self.cleansing["deduplicate"][-1]["key"]),
                target_filter="target.service_date IN ({})".format(
                    ", ".join(f"DATE'{service_date}'" for service_date in batch_service_dates))
                if batch_service_dates else None, cluster_by=source.cluster_by)
            for check in self.cleansing.get("consistency_checks", []):
                keys_in_batch = unique_rows.select(check["key"]).distinct()
                inconsistent_keys = (self.spark.table(cleansed_table)
                                     .join(F.broadcast(keys_in_batch), check["key"], "left_semi")
                                     .groupBy(check["key"])
                                     .agg(F.countDistinct(check["column"]).alias("value_count"))
                                     .where("value_count > 1").count())
                quality_log.record_check(check["check"], "warn", inconsistent_keys, check.get("details", ""))
            self.table_store.save_watermark(watermark_name, newest_load_time)
        finally:
            new_rows.unpersist()
        quality_log.save_and_stop_on_failure()
        return row_count
