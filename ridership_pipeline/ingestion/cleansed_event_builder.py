"""Raw to cleansed for the event sources: decide what is true.

Raw to cleansed is one-to-one: each feed is cleaned into its own cleansed table (and its own
quarantine table), so each feed's job writes only its own tables. Feeds that conform to the
stop_event record (ShuttleOps, RideLink) share one set of columns, one row per vehicle stop
visit, and the curated layer combines them.

Every source data check runs here, once: first the new raw rows against the source's
contract (raw judges nothing), then each row. Nothing here, or in the cleansers, knows a
vendor: what is particular to a feed is its cleansing block in pipeline_config.yml.
  stop_event feed   StopEventCleanser maps it onto the stop_event columns with the fixes its
                    config switches on; this class does the rest the same way for every feed:
                    watermark, deduplication, batch checks, MERGE and quarantine.
  any other feed    DeduplicatedEventTableBuilder builds its table from its keys and checks
                    (badge taps: rider data, never read by curated).
A new vendor is a config entry.

Incremental: each run reads only bronze rows loaded after the last processed load time
(a watermark in audit.pipeline_state) and MERGEs on event_key, so a re-run, a re-sent
file or a reset watermark can never double-count.
"""
import logging
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition
from ridership_pipeline.ingestion.deduplicated_event_table_builder import DeduplicatedEventTableBuilder
from ridership_pipeline.ingestion.stop_event_cleanser import StopEventCleanser

logger = logging.getLogger(__name__)

class CleansedEventBuilder:
    FACT_COLUMNS = (
        "event_key", "source_system", "source_event_id", "client_code", "vehicle_id", "route_id",
        "trip_id", "stop_id", "stop_sequence", "event_ts_utc", "event_ts_local", "service_date",
        "local_hour", "boardings", "alightings", "time_quality", "stop_inferred", "counts_were_text",
        "door_id", "payload_hash", "first_arrival_date", "_updated_at")
    QUARANTINE_COLUMNS = ("quarantine_key", "source_system", "reason", "raw_record",
                          "_arrival_date", "quarantined_at")
    # A changed value in any of these columns means the source corrected the event.
    PAYLOAD_COLUMNS = ("client_code", "vehicle_id", "route_id", "trip_id", "stop_id",
                       "event_ts_utc", "boardings", "alightings")

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the transformation to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def build_cleansed_event_source(self, source_name: str) -> int:
        """Clean one feed's new raw rows into its own cleansed table; return the rows written.

        Reads the raw rows loaded after the feed's watermark, checks them against the contract,
        then a stop_event feed is cleaned, deduplicated, checked, MERGEd into its cleansed and
        quarantine tables, and any other feed is built by DeduplicatedEventTableBuilder. The
        watermark moves last: a failed batch is not merged and its watermark stays put, so the
        next run retries the same rows.

        Raises:
            ValueError: if source_name is not a configured event source.
            PipelineError: if the reference tables are missing, a fail-severity check fails, or a
                write fails.
        """
        source = self.settings.source(source_name)
        if source.type != "event":
            raise ValueError(f"Source '{source_name}' is a {source.type} source; it is cleansed by build_reference_table")
        raw_table = self.settings.table_name("raw", source.raw_schema, source.raw_table_name)
        if not self.table_store.table_exists(raw_table):
            logger.warning("Cleansed %s skipped: %s does not exist yet (no files ingested)", source_name, raw_table)
            return 0
        dimensions = ("client", "route", "stop") if source.conforms_to == "stop_event" else ("client",)
        self.table_store.require_tables({self.settings.table_name("cleansed", "reference", f"dim_{dimension}"):
                                         f"cleansed_{dimension}s" for dimension in dimensions},
                                        step_name=f"cleansed_{source_name}")
        quality_log = QualityCheckRecorder(self.spark, self.settings, "cleansed", source_name)
        watermark_name = f"silver_watermark_{source_name}"
        new_raw_rows, newest_load_time = self.table_store.read_rows_loaded_after_watermark(raw_table, watermark_name)
        if newest_load_time is None:
            quality_log.record_check("new_bronze_rows", "info", 0, "nothing new")
            quality_log.save_and_stop_on_failure()
            return 0
        self.record_contract_checks(source, quality_log, new_raw_rows)
        quality_log.save_and_stop_on_failure()     # a missing contract field stops here: nothing merged

        source_cleanser = self.create_source_cleanser(source)
        new_raw_rows = new_raw_rows.cache()
        try:
            if source.conforms_to != "stop_event":
                return source_cleanser.build_cleansed_table(new_raw_rows, quality_log, watermark_name, newest_load_time)
            clients, routes, stops = (self.spark.table(self.settings.table_name("cleansed", "reference", f"dim_{dimension}"))
                                      for dimension in dimensions)
            return self.merge_new_source_batch(source, source_cleanser, new_raw_rows, clients, routes,
                                               stops, quality_log, watermark_name, newest_load_time)
        finally:
            new_raw_rows.unpersist()

    def record_contract_checks(self, source: SourceDefinition, quality_log: QualityCheckRecorder,
                               new_raw_rows: DataFrame) -> None:
        """Compare this batch's raw rows with the source's contract (raw kept them as they arrived).

        CSV: a contract field missing from the raw table fails the batch, so nothing is merged and
        the fixed file is picked up next run; an extra column is a warning and stays in raw.
        JSON lines: fields outside the contract are a warning; fields the source announced
        (cleansing.announced_new_fields) are counted while they roll out.
        """
        if source.format == "csv":
            arrived_columns = {column for column in new_raw_rows.columns if not column.startswith("_")}
            unexpected_columns = sorted(arrived_columns - set(source.fields))
            missing_columns = sorted(set(source.fields) - arrived_columns)
            quality_log.record_check("unexpected_columns", "warn", len(unexpected_columns), ",".join(unexpected_columns))
            quality_log.record_check("missing_columns", "fail", len(missing_columns), ",".join(missing_columns))
            return
        unexpected_fields = (new_raw_rows.select(F.explode(F.expr("json_object_keys(value)")).alias("field"))
                             .where(~F.col("field").isin(*source.fields))
                             .groupBy("field").count().collect())
        quality_log.record_check("unexpected_json_fields", "warn", sum(row["count"] for row in unexpected_fields),
                                 ",".join(sorted(row["field"] for row in unexpected_fields)))
        for field in source.cleansing.get("announced_new_fields", []):
            quality_log.record_check(f"new_field_{field}_present", "info",
                                     new_raw_rows.where(F.col("value").contains(f'"{field}"')).count(),
                                     "announced by the source and added to the contract")

    def create_source_cleanser(self, source: SourceDefinition):
        """The feed's cleanser, built from its cleansing config: StopEventCleanser for a stop_event
        feed, DeduplicatedEventTableBuilder for any other."""
        if source.conforms_to == "stop_event":
            return StopEventCleanser(self.spark, self.settings, source)
        return DeduplicatedEventTableBuilder(self.spark, self.settings, source)

    def merge_new_source_batch(self, source: SourceDefinition, source_cleanser, new_bronze_rows: DataFrame,
                                clients: DataFrame, routes: DataFrame, stops: DataFrame,
                                quality_log: QualityCheckRecorder, watermark_name: str, newest_load_time: str) -> int:
        """Clean, deduplicate, check and MERGE one feed's new raw rows into its own cleansed and quarantine
        tables, then move its watermark.

        Returns:
            The number of unique events in the batch.

        Raises:
            PipelineError: if a fail-severity check fails (nothing is merged) or a write fails.
        """
        clean_events, quarantined = source_cleanser.clean_events(new_bronze_rows, clients, routes, stops)
        clean_events = clean_events.cache()
        try:
            unique_events = self.deduplicate_events(clean_events)

            self.record_batch_quality_checks(quality_log, source_cleanser, new_bronze_rows, clean_events,
                                              quarantined, unique_events)
            quality_log.save_and_stop_on_failure()   # a failed batch is not merged; the watermark stays put

            self.merge_stop_events(unique_events, source)
            self.table_store.upsert_changed_rows(
                quarantined.select(*self.QUARANTINE_COLUMNS).dropDuplicates(["quarantine_key"]),
                self.settings.table_name("cleansed", source.quarantine_schema, source.quarantine_table_name),
                ["quarantine_key"], cluster_by=["_arrival_date"])
            self.table_store.save_watermark(watermark_name, newest_load_time)
            unique_event_count = unique_events.count()
            logger.info("Silver %s: %s unique events merged, %s quarantined", source.name, unique_event_count,
                        quarantined.count())
            return unique_event_count
        finally:
            clean_events.unpersist()

    def deduplicate_events(self, clean_events: DataFrame) -> DataFrame:
        """One row per event_key: the earliest delivery wins, the first arrival date is kept, and a
        payload hash marks what a later correction would change."""
        earliest_delivery_first = (Window.partitionBy("event_key")
                                   .orderBy(F.col("_arrival_date").asc_nulls_last(), "_ingested_at"))
        payload_hash = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(column).cast("string"), F.lit("~"))
                                                 for column in self.PAYLOAD_COLUMNS]), 256)
        return (clean_events
                .withColumn("first_arrival_date", F.min("_arrival_date").over(Window.partitionBy("event_key")))
                .withColumn("delivery_rank", F.row_number().over(earliest_delivery_first))
                .where("delivery_rank = 1").drop("delivery_rank")
                .withColumn("payload_hash", payload_hash))

    def merge_stop_events(self, unique_events: DataFrame, source: SourceDefinition) -> None:
        """MERGE deduplicated stop events into the feed's own cleansed table, limited to their service dates.

        Only those dates can match, so the MERGE reads and rewrites only their files (the table is
        clustered by service_date), not the whole history. A correction that moves an event to
        another date would leave its old row: the integrity gate's key check looks for that.

        Raises:
            PipelineError: if the MERGE fails.
        """
        service_dates = sorted(str(row[0]) for row in unique_events.select("service_date").distinct().collect())
        if not service_dates:   # every row was quarantined
            return
        self.table_store.upsert_changed_rows(
            unique_events.withColumn("_updated_at", F.current_timestamp()).select(*self.FACT_COLUMNS),
            self.settings.table_name("cleansed", source.cleansed_schema, source.cleansed_table_name),
            ["event_key"], change_detection_column="payload_hash", columns_never_updated=["first_arrival_date"],
            target_filter="target.service_date IN ({})".format(
                ", ".join(f"DATE'{service_date}'" for service_date in service_dates)),
            cluster_by=source.cluster_by)

    def record_batch_quality_checks(self, quality_log: QualityCheckRecorder, source_cleanser,
                                     new_bronze_rows: DataFrame, clean_events: DataFrame,
                                     quarantined: DataFrame, unique_events: DataFrame) -> None:
        """Record the findings for this run's new rows only; each maps to a finding in docs/data_quality_findings.md.

        quarantine_rate_above_limit is the one fail-severity check here: above
        max_quarantine_percent the batch is probably a bad file, so it must not be merged. The
        feed's own checks come from its cleanser's record_source_checks.
        """
        bronze_row_count = new_bronze_rows.count()
        clean_row_count = clean_events.count()
        quarantined_row_count = quarantined.count()
        quarantine_percent = 100.0 * quarantined_row_count / bronze_row_count if bronze_row_count else 0.0
        max_percent = self.settings.max_quarantine_percent

        quality_log.record_check("rows_read", "info", 0, f"{bronze_row_count} new bronze rows")
        quality_log.record_check("duplicate_deliveries_removed", "warn", clean_row_count - unique_events.count(),
                                 "same event delivered more than once in this batch")
        quality_log.record_check("quarantined_rows", "quarantine", quarantined_row_count, "see the feed's quarantine table")
        quality_log.record_check("quarantine_rate_above_limit", "fail", 1 if quarantine_percent > max_percent else 0,
                                 f"{quarantine_percent:.2f}% vs limit {max_percent}%")
        quality_log.record_check("late_rows", "info",
                                 unique_events.where(F.datediff("first_arrival_date", "service_date") > 1).count(),
                                 "arrived 2+ days after service date")
        vehicle_table = self.settings.table_name("cleansed", "reference", "dim_vehicle")
        if self.table_store.table_exists(vehicle_table):
            known_vehicles = self.spark.table(vehicle_table).select("client_code", "vehicle_id").distinct()
            unknown_vehicles = (unique_events.join(F.broadcast(known_vehicles), ["client_code", "vehicle_id"], "left_anti")
                                .groupBy("client_code", "vehicle_id")
                                .agg(F.count("*").alias("visits"), F.sum("boardings").alias("boardings")).collect())
            quality_log.record_check(
                "unknown_vehicle", "warn", sum(vehicle["visits"] for vehicle in unknown_vehicles),
                "; ".join(f"{vehicle['client_code']} {vehicle['vehicle_id']}: {vehicle['visits']} visits, "
                          f"{vehicle['boardings']} boardings (kept, billed)" for vehicle in unknown_vehicles))
        else:
            quality_log.record_check("unknown_vehicle", "warn", unique_events.count(),
                                     "no vehicle list loaded yet (run cleansed_vehicles): every vehicle is unknown")
        source_cleanser.record_source_checks(quality_log, clean_events)
