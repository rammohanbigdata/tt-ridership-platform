"""Gold layer: one table per business question.

Operations (rebuilt only for service dates changed since the last gold run, so late data
corrects the right day; atomic replaceWhere):
  gold.ops_route_stop_hour   load and occupancy by client, date, route, stop and hour
  gold.route_day_capacity    trips, boardings and peak occupancy by route and day
Finance:
  finance.billing_monthly_current   live count, moves as late data lands
  finance.billing_monthly_closed    written once at close, never rebuilt
  finance.billing_adjustments       boardings that arrived after a month closed
(current - closed - adjustments must be 0: checked by CuratedQualityChecks after every run.)
"""
import logging
import re
from typing import List, Optional, Tuple
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings

logger = logging.getLogger(__name__)


class CuratedTableBuilder:
    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the aggregation to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def build_curated_tables(self) -> List[str]:
        """Rebuild the Ops tables for the changed service dates and the Finance tables for their months.

        Returns:
            The service dates whose Ops rows were rebuilt (empty when nothing changed).

        Raises:
            PipelineError: if a silver input table is missing or a gold write fails. The gold
                watermark moves only after every table is written, so a failed run is retried in full.
        """
        self.table_store.require_tables({
            self.settings.table_name("cleansed", "reference", "dim_vehicle"): "cleansed_vehicles",
            self.settings.table_name("cleansed", "reference", "dim_stop"): "cleansed_stops",
            self.settings.table_name("cleansed", "reference", "dim_route"): "cleansed_routes",
            self.settings.table_name("cleansed", "reference", "dim_client"): "cleansed_clients"}, step_name="curated")
        # Every feed's cleansed stop-event table, combined: curated is where the feeds meet.
        stop_events = self.table_store.read_tables_as_one(self.settings.stop_event_tables())
        if stop_events is None:
            raise PipelineError("No cleansed stop-event table exists yet: " + ", ".join(self.settings.stop_event_tables()),
                                step_name="curated", suggested_action="run the cleansed_<source> step of a stop-event feed")
        vehicle_history = self.spark.table(self.settings.table_name("cleansed", "reference", "dim_vehicle"))
        stops = self.spark.table(self.settings.table_name("cleansed", "reference", "dim_stop"))
        routes = self.spark.table(self.settings.table_name("cleansed", "reference", "dim_route"))
        clients = self.spark.table(self.settings.table_name("cleansed", "reference", "dim_client"))

        changed_service_dates, newest_update_time, newest_reference_change = \
            self.find_service_dates_changed_since_last_run(stop_events)
        if changed_service_dates:
            changed_events = stop_events.where(
                F.col("service_date").isin([F.lit(service_date).cast("date") for service_date in changed_service_dates]))
            trip_loads = self.calculate_trip_passenger_loads(changed_events, vehicle_history, stops).cache()
            try:
                self.table_store.replace_rows_with_values(
                    self.summarize_route_stop_hour(trip_loads, routes, stops),
                    self.settings.table_name("curated", "operations", "ops_route_stop_hour"), "service_date",
                    changed_service_dates)
                self.table_store.replace_rows_with_values(
                    self.summarize_route_day_capacity(trip_loads, routes, clients),
                    self.settings.table_name("curated", "operations", "route_day_capacity"), "service_date",
                    changed_service_dates)
            finally:
                trip_loads.unpersist()
            logger.info("Gold: rebuilt %s service dates (%s to %s)", len(changed_service_dates),
                        changed_service_dates[0], changed_service_dates[-1])
        else:
            logger.info("Gold: no service dates changed since the last run")

        self.build_finance_billing_tables(stop_events, sorted({service_date[:7]
                                                              for service_date in changed_service_dates}))
        if newest_update_time:
            self.table_store.save_watermark("gold_watermark", newest_update_time)
        if newest_reference_change:
            self.table_store.save_watermark("gold_reference_change_watermark", newest_reference_change)
        return changed_service_dates

    def calculate_trip_passenger_loads(self, stop_events: DataFrame, vehicle_history: DataFrame,
                                       stops: DataFrame) -> DataFrame:
        """Passenger load after each stop, the vehicle capacity on that date, and per-visit flags.

        Load = running sum of (boardings - alightings) in stop order within a trip. Stop order,
        not timestamp, is used so events with a broken timestamp still land in the right place.
        A negative load is a counter error: kept in raw_load, floored at 0 in load, and flagged.
        Occupancy above 100% is real crowding and is never capped.
        """
        per_trip = Window.partitionBy("client_code", "vehicle_id", "trip_id")
        per_trip_up_to_this_stop = (per_trip.orderBy("stop_sequence", F.col("event_ts_utc").asc_nulls_last())
                                    .rowsBetween(Window.unboundedPreceding, Window.currentRow))
        stops_per_route = stops.groupBy("client_code", "route_id").agg(F.count("*").alias("route_stop_count"))
        capacity_versions = vehicle_history.select("client_code", "vehicle_id", "total_capacity",
                                                   "valid_from", "valid_to")
        visits = (stop_events
                  .withColumn("raw_load", F.sum(F.col("boardings") - F.col("alightings")).over(per_trip_up_to_this_stop))
                  .withColumn("load", F.greatest(F.col("raw_load"), F.lit(0)))
                  .withColumn("trip_visits", F.count("*").over(per_trip))
                  .join(stops_per_route, ["client_code", "route_id"], "left")
                  .withColumn("trip_incomplete", F.col("trip_visits") < F.col("route_stop_count"))
                  .alias("visit"))
        capacity_on_service_date = ((F.col("visit.client_code") == F.col("capacity.client_code"))
                                    & (F.col("visit.vehicle_id") == F.col("capacity.vehicle_id"))
                                    & (F.col("visit.service_date") >= F.col("capacity.valid_from"))
                                    & (F.col("visit.service_date") < F.col("capacity.valid_to")))
        return (visits.join(capacity_versions.alias("capacity"), capacity_on_service_date, "left")
                .select("visit.*", "capacity.total_capacity")
                .withColumn("unknown_vehicle", F.col("total_capacity").isNull())
                .withColumn("occupancy_pct", F.round(100.0 * F.col("load") / F.col("total_capacity"), 2))
                .withColumn("over_capacity", F.col("load") > F.col("total_capacity")))

    def close_billing_month(self, service_month: str, closed_by: str = "close_job") -> None:
        """Month-end close: snapshot the current count once. A closed month is never overwritten.

        Args:
            service_month: the month to close, YYYY-MM.
            closed_by: who or what closed it, kept for audit.

        Raises:
            ValueError: if service_month is not YYYY-MM.
            PipelineError: if the month is already closed, or there is no current billing for it.
        """
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", service_month or ""):
            raise ValueError(f"service_month must be YYYY-MM, got '{service_month}'")
        current_table = self.settings.table_name("curated", "finance", "billing_monthly_current")
        self.table_store.require_tables({current_table: "curated"}, step_name="close_month")
        closed_table = self.settings.table_name("curated", "finance", "billing_monthly_closed")
        if (self.table_store.table_exists(closed_table)
                and self.spark.table(closed_table).where(F.col("service_month") == service_month).count()):
            raise PipelineError(f"{service_month} is already closed; closed months are never overwritten",
                                step_name="close_month",
                                suggested_action="late boardings for a closed month appear in finance.billing_adjustments")
        closed_snapshot = (self.spark.table(current_table)
                           .where(F.col("service_month") == service_month)
                           .select("client_code", "service_month",
                                   F.col("billable_boardings").alias("billed_boardings"), "rate_per_boarding",
                                   F.current_date().alias("closed_on"), F.lit(closed_by).alias("closed_by"),
                                   F.current_timestamp().alias("_closed_at")))
        if closed_snapshot.count() == 0:
            raise PipelineError(f"No billable boardings for {service_month}: refusing to close an empty month",
                                step_name="close_month",
                                suggested_action="check the month and that the transform job has run")
        self.table_store.upsert_changed_rows(closed_snapshot, closed_table, ["client_code", "service_month"])
        logger.info("Closed billing month %s (closed by %s)", service_month, closed_by)

    def find_service_dates_changed_since_last_run(self, stop_events: DataFrame
                                                  ) -> Tuple[List[str], Optional[str], Optional[str]]:
        """Service dates to rebuild, the newest fact update time, and the newest reference change time.

        A date is rebuilt when its fact rows were updated after the last gold run, or when a
        reference change logged since then (a vehicle's capacity, a route or stop name, a client)
        affects it: that client's dates from the change's first date, or all of its dates when
        the change has no date. The first run (no watermark or no Ops table yet) returns every date.
        """
        last_gold_run = self.table_store.read_watermark("gold_watermark")
        ops_table_exists = self.table_store.table_exists(
            self.settings.table_name("curated", "operations", "ops_route_stop_hour"))
        changed_events = stop_events
        if last_gold_run and ops_table_exists:
            changed_events = stop_events.where(F.col("_updated_at") > F.to_timestamp(F.lit(last_gold_run)))
        # One pass over the changed rows only (data skipping on _updated_at), never the whole fact.
        # The time is formatted inside Spark (WATERMARK_TIME_FORMAT), never collected as a timestamp.
        changed_dates_and_newest_update = (changed_events
                                           .groupBy("service_date")
                                           .agg(F.date_format(F.max("_updated_at"), self.table_store.WATERMARK_TIME_FORMAT)
                                                .alias("newest_update")).collect())
        changed_service_dates = {str(row["service_date"]) for row in changed_dates_and_newest_update}
        newest_update_time = max((row["newest_update"] for row in changed_dates_and_newest_update), default=None)

        # Dates a reference change affects, from the small reference_changes log.
        last_reference_change = self.table_store.read_watermark("gold_reference_change_watermark")
        reference_changes = self.spark.table(self.settings.table_name("curated", "audit", "reference_changes"))
        if last_reference_change:
            reference_changes = reference_changes.where(
                F.col("changed_at") > F.to_timestamp(F.lit(last_reference_change)))
        changed_clients = (reference_changes.groupBy("client_code")
                           .agg(F.max(F.col("changed_from_date").isNull().cast("int")).alias("all_dates"),
                                F.min("changed_from_date").alias("changed_from_date"),
                                F.date_format(F.max("changed_at"), self.table_store.WATERMARK_TIME_FORMAT)
                                .alias("newest_change")).collect())
        newest_reference_change = max((row["newest_change"] for row in changed_clients), default=None)
        if changed_clients and last_gold_run and ops_table_exists:
            affected_rows = F.lit(False)
            for client in changed_clients:
                client_rows = F.col("client_code") == F.lit(client["client_code"])
                if not client["all_dates"]:
                    client_rows = client_rows & (F.col("service_date") >= F.lit(client["changed_from_date"]))
                affected_rows = affected_rows | client_rows
            changed_service_dates |= {str(row[0]) for row in
                                      stop_events.where(affected_rows).select("service_date").distinct().collect()}
        return sorted(changed_service_dates), newest_update_time, newest_reference_change

    def summarize_route_stop_hour(self, trip_loads: DataFrame, routes: DataFrame, stops: DataFrame) -> DataFrame:
        """gold.ops_route_stop_hour rows: load, occupancy and flag counts per client, date, route, stop and hour."""
        route_stop_hours = (trip_loads
                            .groupBy("client_code", "service_date", "route_id", "stop_id", "stop_sequence", "local_hour")
                            .agg(F.sum("boardings").alias("boardings"),
                                 F.sum("alightings").alias("alightings"),
                                 F.count("*").alias("stop_visits"),
                                 F.round(F.avg("load"), 2).alias("avg_load"),
                                 F.max("load").alias("peak_load"),
                                 F.round(F.avg("occupancy_pct"), 2).alias("avg_occupancy_pct"),
                                 F.max("occupancy_pct").alias("peak_occupancy_pct"),
                                 F.sum(F.col("over_capacity").cast("int")).alias("over_capacity_visits"),
                                 F.sum(F.col("unknown_vehicle").cast("int")).alias("unknown_vehicle_visits"),
                                 F.sum(F.col("stop_inferred").cast("int")).alias("inferred_stop_visits"),
                                 F.sum((F.col("raw_load") < 0).cast("int")).alias("negative_load_visits"),
                                 F.sum((F.col("time_quality") != "ok").cast("int")).alias("time_flagged_visits")))
        return (route_stop_hours
                .join(routes.select("client_code", "route_id", "route_name"), ["client_code", "route_id"], "left")
                .join(stops.select("client_code", "stop_id", "stop_name"), ["client_code", "stop_id"], "left")
                .withColumn("hour_known", F.col("local_hour").isNotNull())
                .withColumn("_computed_at", F.current_timestamp()))

    def summarize_route_day_capacity(self, trip_loads: DataFrame, routes: DataFrame, clients: DataFrame) -> DataFrame:
        """gold.route_day_capacity rows: trips, boardings, peak occupancy and crowding per route and day."""
        route_day_keys = ["client_code", "service_date", "route_id"]
        trips_per_route_day = (trip_loads
                               .select(*route_day_keys, "vehicle_id", "trip_id", "trip_incomplete").distinct()
                               .groupBy(*route_day_keys)
                               .agg(F.count("*").alias("trips"),
                                    F.sum(F.col("trip_incomplete").cast("int")).alias("incomplete_trips")))
        visits_per_route_day = trip_loads.groupBy(*route_day_keys).agg(
            F.sum("boardings").alias("boardings"),
            F.sum("alightings").alias("alightings"),
            F.max("occupancy_pct").alias("peak_occupancy_pct"),
            F.sum(F.col("over_capacity").cast("int")).alias("over_capacity_visits"),
            F.sum(F.when(F.col("unknown_vehicle"), F.col("boardings")).otherwise(0)).alias("unknown_vehicle_boardings"))
        return (visits_per_route_day.join(trips_per_route_day, route_day_keys)
                .join(routes.select("client_code", "route_id", "route_name"), ["client_code", "route_id"], "left")
                .join(clients.select("client_code", "client_name"), "client_code", "left")
                .withColumn("week_start", F.to_date(F.date_trunc("week", "service_date")))
                .withColumn("was_over_capacity", F.col("over_capacity_visits") > 0)
                .withColumn("_computed_at", F.current_timestamp()))

    def build_finance_billing_tables(self, stop_events: DataFrame, changed_months: List[str]) -> None:
        """Rebuild current billing and late adjustments for the changed months, seed closed months
        from the invoice, then rebuild the reconciliation.

        Only the months touched by changed service dates are recomputed from the fact (their
        rows are replaced, so a re-run is idempotent); the reconciliation is built from the small
        month-grain tables. Closed months are insert-only: an existing closed month is never changed.
        """
        invoice_table = self.settings.table_name("cleansed", "reference", "invoice_source")
        closed_table = self.settings.table_name("curated", "finance", "billing_monthly_closed")
        current_table = self.settings.table_name("curated", "finance", "billing_monthly_current")
        invoice_exists = self.table_store.table_exists(invoice_table)

        rate_per_boarding = self.settings.default_rate_per_boarding
        if invoice_exists:
            invoiced_rate = self.spark.table(invoice_table).agg(F.max("rate_per_boarding")).collect()[0][0]
            rate_per_boarding = float(invoiced_rate) if invoiced_rate is not None else rate_per_boarding
        changed_month_starts = [F.lit(f"{month}-01").cast("date") for month in changed_months]
        events_by_month = (stop_events
                           .where(F.trunc("service_date", "month").isin(changed_month_starts) if changed_months
                                  else F.lit(False))
                           .withColumn("service_month", F.date_format("service_date", "yyyy-MM")))
        current_billing = (events_by_month.groupBy("client_code", "service_month")
                           .agg(F.sum("boardings").cast("long").alias("billable_boardings"),
                                F.max("first_arrival_date").alias("last_arrival_date"))
                           .withColumn("rate_per_boarding", F.lit(rate_per_boarding).cast("decimal(10,2)"))
                           .withColumn("amount", (F.col("billable_boardings") * F.col("rate_per_boarding"))
                                       .cast("decimal(12,2)"))
                           .withColumn("_computed_at", F.current_timestamp()))
        self.table_store.replace_rows_with_values(current_billing, current_table, "service_month", changed_months)
        if not self.table_store.table_exists(current_table):   # no fact rows yet: an empty table
            self.table_store.overwrite_table(current_billing.limit(0), current_table)

        # Closed months are seeded from Finance's invoice file, insert-only: never changed afterwards.
        if invoice_exists:
            invoiced_months = self.spark.table(invoice_table).select(
                "client_code", "service_month", "billed_boardings", "rate_per_boarding", "closed_on",
                F.lit("finance_invoice_file").alias("closed_by"), F.current_timestamp().alias("_closed_at"))
            self.table_store.upsert_changed_rows(invoiced_months, closed_table, ["client_code", "service_month"])
        if not self.table_store.table_exists(closed_table):
            return

        closed_billing = self.spark.table(closed_table)
        late_adjustments = (events_by_month
                            .join(closed_billing.select("client_code", "service_month", "closed_on", "rate_per_boarding"),
                                  ["client_code", "service_month"])
                            .where(F.col("first_arrival_date") > F.col("closed_on"))
                            .groupBy("client_code", "service_month", F.col("first_arrival_date").alias("arrival_date"),
                                     "rate_per_boarding")
                            .agg(F.sum("boardings").cast("long").alias("late_boardings"))
                            .withColumn("amount", (F.col("late_boardings") * F.col("rate_per_boarding"))
                                        .cast("decimal(12,2)")))
        adjustments_table = self.settings.table_name("curated", "finance", "billing_adjustments")
        changed_closed_months = sorted(row["service_month"] for row in closed_billing.select("service_month")
                                       .where(F.col("service_month").isin(changed_months)).distinct().collect())
        self.table_store.replace_rows_with_values(
            late_adjustments.where(F.col("service_month").isin(changed_closed_months)), adjustments_table,
            "service_month", changed_closed_months)
        if not self.table_store.table_exists(adjustments_table):   # no late boardings yet: an empty table
            self.table_store.overwrite_table(late_adjustments.limit(0), adjustments_table)

