"""Checks on our own tables: they guard gold and billing. Source data quality is not judged here:
every source finding is recorded once, in its feed's cleansed step.

check_cleansed_tables_before_curated  the integrity gate, before gold. A failure stops the job,
                              so gold and every dashboard on it keep the last good numbers.
check_curated_reconciliation  runs after the curated step: reconciliations that protect billing.
check_yesterday_data_freshness  the 6:30 AM Central check: did every client in service deliver yesterday?
"""
import datetime as dt
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings

class CuratedQualityChecks:
    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the checks to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def check_cleansed_tables_before_curated(self) -> None:
        """The integrity gate before gold: our own combined stop-event tables are safe to publish.

        Source data quality is judged once, in each feed's cleansed step; this only checks what no
        single feed can see: the combined tables have rows, and no event key appears twice. Key
        uniqueness looks up the keys changed since the last gold run across the whole fact (one
        narrow column), because the date-limited MERGE could leave an old row behind when a
        correction moves an event to another service date.

        Raises:
            PipelineError: if no stop-event table exists or a check fails; gold then keeps the
                last good numbers.
        """
        quality_log = QualityCheckRecorder(self.spark, self.settings, "curated", "stop_events")
        # Every feed's cleansed stop-event table, combined: the conformed fact the curated layer uses.
        stop_events = self.table_store.read_tables_as_one(self.settings.stop_event_tables())
        if stop_events is None:
            raise PipelineError("No cleansed stop-event table exists yet: " + ", ".join(self.settings.stop_event_tables()),
                                step_name="integrity_gate",
                                suggested_action="run the cleansed_<source> step of a stop-event feed")
        last_gold_run = self.table_store.read_watermark("gold_watermark")
        changed_keys = (stop_events.where(F.col("_updated_at") > F.to_timestamp(F.lit(last_gold_run)))
                        if last_gold_run else stop_events).select("event_key").distinct()
        quality_log.record_check("fact_has_rows", "fail", 1 if stop_events.limit(1).count() == 0 else 0)
        duplicated_keys = (stop_events.select("event_key")
                           .join(F.broadcast(changed_keys) if last_gold_run else changed_keys, "event_key", "left_semi")
                           .groupBy("event_key").count().where("count > 1").count())
        quality_log.record_check("fact_key_unique", "fail", duplicated_keys,
                                 "changed event keys found more than once in the fact")
        quality_log.save_and_stop_on_failure()

    def check_curated_reconciliation(self) -> None:
        """Reconciliations that protect billing, run after gold is written.

        Fails if Ops and Finance disagree on monthly boardings, or a closed month no longer
        equals the invoice. Warns on unexplained billing differences, incomplete trips and
        negative loads; reports late boardings and over-capacity visits as information.

        Raises:
            PipelineError: if a gold or finance table is missing or a fail-severity check fails.
        """
        self.table_store.require_tables({
            self.settings.table_name("curated", "operations", "ops_route_stop_hour"): "curated",
            self.settings.table_name("curated", "operations", "route_day_capacity"): "curated",
            self.settings.table_name("curated", "finance", "billing_monthly_current"): "curated"}, step_name="curated_checks")
        quality_log = QualityCheckRecorder(self.spark, self.settings, "curated", "reconciliation")
        ops_route_stop_hour = self.spark.table(self.settings.table_name("curated", "operations", "ops_route_stop_hour"))
        ops_boardings_per_month = (ops_route_stop_hour
                                   .groupBy("client_code", F.date_format("service_date", "yyyy-MM").alias("service_month"))
                                   .agg(F.sum("boardings").alias("ops_boardings")))
        current_billing = self.spark.table(self.settings.table_name("curated", "finance", "billing_monthly_current"))
        months_that_disagree = (ops_boardings_per_month.join(current_billing, ["client_code", "service_month"], "full")
                                .where(~F.coalesce("ops_boardings", F.lit(0))
                                       .eqNullSafe(F.coalesce("billable_boardings", F.lit(0)))).count())
        quality_log.record_check("ops_equals_billing", "fail", months_that_disagree,
                                 "monthly boardings in Ops and Finance tables must agree")

        invoice_table = self.settings.table_name("cleansed", "reference", "invoice_source")
        closed_table = self.settings.table_name("curated", "finance", "billing_monthly_closed")
        if self.table_store.table_exists(invoice_table) and self.table_store.table_exists(closed_table):
            closed_months_changed = (self.spark.table(invoice_table).alias("invoice")
                                     .join(self.spark.table(closed_table).alias("closed"),
                                           ["client_code", "service_month"], "left")
                                     .where(~F.col("invoice.billed_boardings").eqNullSafe(F.col("closed.billed_boardings")))
                                     .count())
            quality_log.record_check("closed_month_unchanged", "fail", closed_months_changed,
                                     "closed billing must equal the invoice")
            # Each closed month: today's count - what was invoiced - the late boardings shown as adjustments.
            adjustments_table = self.settings.table_name("curated", "finance", "billing_adjustments")
            late_boardings_per_month = (self.spark.table(adjustments_table).groupBy("client_code", "service_month")
                                        .agg(F.sum("late_boardings").alias("late_boardings"))
                                        if self.table_store.table_exists(adjustments_table) else None)
            reconciliation = (self.spark.table(closed_table).select("client_code", "service_month", "billed_boardings")
                              .join(current_billing.select("client_code", "service_month", "billable_boardings"),
                                    ["client_code", "service_month"], "left"))
            if late_boardings_per_month is not None:
                reconciliation = reconciliation.join(late_boardings_per_month, ["client_code", "service_month"], "left")
            else:
                reconciliation = reconciliation.withColumn("late_boardings", F.lit(0))
            reconciliation = (reconciliation.fillna(0, ["late_boardings", "billable_boardings"])
                              .withColumn("unexplained_difference", F.col("billable_boardings")
                                          - F.col("billed_boardings") - F.col("late_boardings")))
            quality_log.record_check("billing_reconciles", "warn",
                                     reconciliation.where("unexplained_difference != 0").count(),
                                     "current - closed - late adjustments should be 0")
            late_boardings = reconciliation.agg(F.sum("late_boardings")).collect()[0][0] or 0
            quality_log.record_check("late_boardings_after_close", "info", int(late_boardings),
                                     "shown to Finance as adjustments, closed month untouched")

        capacity_totals = (self.spark.table(self.settings.table_name("curated", "operations", "route_day_capacity"))
                           .agg(F.sum("incomplete_trips").alias("incomplete_trips"),
                                F.sum("over_capacity_visits").alias("over_capacity_visits"),
                                F.sum("trips").alias("trips")).collect()[0])
        quality_log.record_check("incomplete_trips", "warn", int(capacity_totals["incomplete_trips"] or 0),
                                 f"of {int(capacity_totals['trips'] or 0)} trips; late data may complete them")
        quality_log.record_check("over_capacity_visits", "info", int(capacity_totals["over_capacity_visits"] or 0),
                                 "real crowding signal; not capped")
        negative_load_visits = ops_route_stop_hour.agg(F.sum("negative_load_visits")).collect()[0][0] or 0
        quality_log.record_check("negative_load_visits", "warn", int(negative_load_visits),
                                 "alightings exceed boardings so far in trip (counter error); floored at 0")
        quality_log.save_and_stop_on_failure()

    def check_yesterday_data_freshness(self, as_of_date: Optional[str] = None) -> None:
        """Every client in service must have data for its yesterday.

        Yesterday is the day before today in the client's own time zone, or the day before
        as_of_date for every client. A client is in service on a day between its
        service_start_date and service_end_date (both inclusive, empty = open), so a client
        added to clients.csv before go-live, or one that has left, does not fail the check.

        Args:
            as_of_date: YYYY-MM-DD, to re-check a past day; empty or None means today.

        Raises:
            ValueError: if as_of_date is not YYYY-MM-DD.
            PipelineError: naming every client in service with no data for its yesterday.
        """
        self.table_store.require_tables({
            self.settings.table_name("cleansed", "reference", "dim_client"): "cleansed_clients",
            self.settings.table_name("curated", "operations", "route_day_capacity"): "curated"}, step_name="freshness")
        quality_log = QualityCheckRecorder(self.spark, self.settings, "curated", "freshness")
        if as_of_date:
            try:
                today = F.lit(dt.date.fromisoformat(as_of_date))
            except ValueError as error:
                raise ValueError(f"as_of_date must be YYYY-MM-DD, got '{as_of_date}'") from error
        else:
            today = F.to_date(F.from_utc_timestamp(F.current_timestamp(), F.col("timezone")))
        clients = (self.spark.table(self.settings.table_name("cleansed", "reference", "dim_client"))
                   .withColumn("expected_service_date", F.date_sub(today, 1)))
        in_service = ((F.col("service_start_date").isNull()
                       | (F.col("service_start_date") <= F.col("expected_service_date")))
                      & (F.col("service_end_date").isNull()
                         | (F.col("expected_service_date") <= F.col("service_end_date"))))
        clients_in_service = clients.where(in_service).select("client_code", "expected_service_date")
        clients_with_data = (self.spark.table(self.settings.table_name("curated", "operations", "route_day_capacity"))
                             .select("client_code", F.col("service_date").alias("expected_service_date"))
                             .distinct())
        missing_clients = sorted(
            f"{row.client_code} ({row.expected_service_date})" for row in
            clients_in_service.join(clients_with_data, ["client_code", "expected_service_date"], "left_anti")
            .collect())
        clients_not_in_service = sorted(row.client_code for row in clients.where(~in_service).collect())
        quality_log.record_check("clients_not_in_service", "info", len(clients_not_in_service),
                                 f"not expected yet or any more: {','.join(clients_not_in_service) or 'none'}")
        quality_log.record_check("yesterday_present_per_client", "fail", len(missing_clients),
                                 f"missing {','.join(missing_clients) or 'none'}")
        quality_log.save_and_stop_on_failure()
