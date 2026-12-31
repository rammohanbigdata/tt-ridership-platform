"""Cleans any stop-event feed into the shared stop_event columns, driven only by its config.

Every feed declares a cleansing block in pipeline_config.yml; nothing here names a vendor:
  columns     stop_event column -> the raw field it comes from (vehicle_id: VehNum)
  timestamp   the raw time field, its zone (utc, or client_local: wall time in the client's
              time zone, with the fall-back and spring-forward hours flagged), optional format,
              and optionally fallback_date_from_trip_id: when the time is unusable (1970), take
              the service date from trip_id and leave the hour unknown
  stop_id     optional fixes: pad_to (restore dropped leading zeros, 859 -> 0859) and
              infer_from_gps (a missing stop is the nearest stop on the route, within
              data_quality.max_stop_distance_meters)
  event_key   the columns that identify one stop visit, an optional prefix, and whether to hash
              them (a natural key) or use them as they are (a source id)
The client comes from the client_code column, or, when rows carry none (client_from_file_prefix),
from _client_code, which raw took from the file name; the route from route_id, or from route_name
looked up in the routes.
JSON counts that arrive as text ("7") are cast like any other and flagged.

Nothing is dropped. A row that cannot be used goes to quarantine with the first reason that
applies, always in this order: missing source id, unknown client, unknown route, vehicle not
numeric, no usable time, counts not numeric, negative counts, missing stop, unknown stop, stop
not on the route. Usable rows with a fixable defect are kept and flagged.
"""
from typing import List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder


class StopEventCleanser:
    METADATA_COLUMNS = ("_arrival_date", "_ingested_at")
    MIN_VALID_YEAR = 2000          # an earlier timestamp (1970) is a device fault, not a reading
    KEY_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"
    FALLBACK_TIME_QUALITY = "invalid_timestamp_date_from_trip"
    EARTH_RADIUS_METERS = 6371000.0

    def __init__(self, spark: SparkSession, settings: PipelineSettings, source: SourceDefinition):
        """Bind the cleanser to one feed's cleansing config."""
        self.spark = spark
        self.settings = settings
        self.source = source
        self.cleansing = source.cleansing
        self.columns = self.cleansing["columns"]
        self.timestamp_settings = self.cleansing["timestamp"]
        self.stop_id_fixes = self.cleansing.get("stop_id", {})
        self.date_fallback = self.timestamp_settings.get("fallback_date_from_trip_id")

    def clean_events(self, raw_rows: DataFrame, clients: DataFrame, routes: DataFrame,
                     stops: DataFrame) -> Tuple[DataFrame, DataFrame]:
        """Raw rows -> (clean stop visits in the stop_event columns, quarantined rows). Lazy: errors
        in the data never raise here.

        Raises:
            ValueError: if raw_rows lacks the raw line (JSON) or a contract field (CSV), or file metadata.
        """
        is_json = self.source.format == "json_lines"
        expected_columns = {"value"} if is_json else set(self.source.fields)
        if self.source.client_from_file_prefix:
            expected_columns.add("_client_code")
        missing_columns = (expected_columns | set(self.METADATA_COLUMNS)) - set(raw_rows.columns)
        if missing_columns:
            raise ValueError(f"{self.source.name} raw rows are missing columns {sorted(missing_columns)}")
        if is_json:
            payload_schema = T.StructType([T.StructField(field, T.StringType()) for field in self.source.fields])
            fields = raw_rows.select("value", *self.metadata_columns(),
                                     F.from_json("value", payload_schema).alias("payload"))
            fields = fields.select("value", *self.metadata_columns(), F.col("value").alias("raw_record"),
                                   F.struct(*[F.trim(F.col(f"payload.{field}")).alias(field)
                                              for field in self.source.fields]).alias("_source"))
        else:
            trimmed = raw_rows.select(*[F.trim(F.col(field)).alias(field) for field in self.source.fields],
                                      *self.metadata_columns())
            fields = trimmed.select(*self.metadata_columns(), F.to_json(F.struct(*self.source.fields)).alias("raw_record"),
                                    F.struct(*self.source.fields).alias("_source"))

        # Map the raw fields onto stop_event columns, numbers cast safely (text that is no number -> null).
        events = fields.select("*", *[F.col(f"_source.{raw_field}").alias(column)
                                      for column, raw_field in self.columns.items()],
                               F.col(f"_source.{self.timestamp_settings['column']}").alias("raw_timestamp"))
        if is_json:
            quoted_count = r'"(' + self.columns["boardings"] + "|" + self.columns["alightings"] + r')"\s*:\s*"'
            events = events.withColumn("counts_were_text", F.col("value").rlike(quoted_count))
        for number_column in ("vehicle_id", "boardings", "alightings"):
            events = events.withColumn(number_column, F.expr(f"try_cast({number_column} AS INT)"))
        events = self.add_client_and_route(events, clients, routes)
        events = self.fix_stop_ids(events, stops)
        events = events.join(stops.select("client_code", "stop_id", F.col("route_id").alias("stop_route_id"),
                                          "stop_sequence", F.col("stop_name").alias("reference_stop_name")),
                             ["client_code", "stop_id"], "left")
        events = self.add_event_times(events)
        if "trip_id" not in self.columns:   # a trip is a route's run on a service date
            events = events.withColumn("trip_id", F.concat_ws("-", "route_id", F.date_format("event_ts_local", "yyyyMMdd"),
                                                              "run_number"))
        events = events.withColumn("quarantine_reason", self.build_quarantine_reason())

        quarantined = events.where(F.col("quarantine_reason").isNotNull()).select(
            F.sha2(F.concat_ws("|", F.lit(self.source.name), "raw_record"), 256).alias("quarantine_key"),
            F.lit(self.source.name).alias("source_system"), F.col("quarantine_reason").alias("reason"),
            "raw_record", "_arrival_date", F.current_timestamp().alias("quarantined_at"))
        clean_events = events.where(F.col("quarantine_reason").isNull())
        return clean_events.select(*self.build_output_columns(clean_events.columns)), quarantined

    def add_client_and_route(self, events: DataFrame, clients: DataFrame, routes: DataFrame) -> DataFrame:
        """Add client_code (from _client_code, which raw took from the file name, when rows carry
        none), the client's time zone (only clients of this source system count), and route_id with
        route_is_known."""
        if self.source.client_from_file_prefix:
            events = events.withColumn("client_code", F.col("_client_code"))
        source_clients = clients.where(F.col("source_system") == self.source.name).select("client_code", "timezone")
        events = events.join(source_clients, "client_code", "left")
        if "route_id" in self.columns:
            return events.join(routes.select("client_code", "route_id", F.lit(True).alias("route_is_known")),
                               ["client_code", "route_id"], "left")
        return events.join(routes.select("client_code", "route_name", "route_id",
                                         F.lit(True).alias("route_is_known")), ["client_code", "route_name"], "left")

    def fix_stop_ids(self, events: DataFrame, stops: DataFrame) -> DataFrame:
        """Apply the feed's stop_id fixes before stops are looked up.

        pad_to          left-pad with zeros to the reference length; flag stop_code_padded.
        infer_from_gps  where stop_id is missing but GPS is present, take the nearest stop on the
                        same client's route (haversine distance), only within
                        max_stop_distance_meters; flag stop_inferred. Anything further stays missing.
        """
        if "pad_to" in self.stop_id_fixes:
            length = self.stop_id_fixes["pad_to"]
            events = (events.withColumn("stop_code_padded", F.length("stop_id") < length)
                      .withColumn("stop_id", F.lpad("stop_id", length, "0")))
        gps = self.stop_id_fixes.get("infer_from_gps")
        if not gps:
            return events
        coordinates = {}
        for column, path in (("gps_latitude", gps["latitude"]), ("gps_longitude", gps["longitude"])):
            coordinates[column] = (F.get_json_object("value", f"$.{path}") if self.source.format == "json_lines"
                                   else F.col(f"_source.{path}")).cast("double")
        events = (events.withColumns(coordinates)
                  .withColumn("row_number_for_inference", F.monotonically_increasing_id()))
        latitude_delta = F.radians(F.col("latitude") - F.col("gps_latitude"))
        longitude_delta = F.radians(F.col("longitude") - F.col("gps_longitude"))
        haversine = (F.sin(latitude_delta / 2) ** 2 + F.cos(F.radians(F.col("gps_latitude")))
                     * F.cos(F.radians(F.col("latitude"))) * F.sin(longitude_delta / 2) ** 2)
        nearest_stops = (events.where(F.col("stop_id").isNull() & F.col("gps_latitude").isNotNull())
                         .select("row_number_for_inference", "client_code", "route_id", "gps_latitude", "gps_longitude")
                         .join(stops.select("client_code", "route_id", F.col("stop_id").alias("nearest_stop_id"),
                                            "latitude", "longitude"), ["client_code", "route_id"])
                         .withColumn("distance_meters", 2 * self.EARTH_RADIUS_METERS * F.asin(F.sqrt(haversine)))
                         .withColumn("distance_rank", F.row_number().over(
                             Window.partitionBy("row_number_for_inference").orderBy("distance_meters")))
                         .where((F.col("distance_rank") == 1)
                                & (F.col("distance_meters") <= self.settings.max_stop_distance_meters))
                         .select("row_number_for_inference", "nearest_stop_id"))
        return (events.join(nearest_stops, "row_number_for_inference", "left")
                .withColumn("stop_inferred", F.col("stop_id").isNull() & F.col("nearest_stop_id").isNotNull())
                .withColumn("stop_id", F.coalesce("stop_id", "nearest_stop_id"))
                .drop("nearest_stop_id", "row_number_for_inference", "gps_latitude", "gps_longitude"))

    def add_event_times(self, events: DataFrame) -> DataFrame:
        """Add event_ts_utc, event_ts_local, service_date, local_hour and time_quality from the raw time.

        utc           the time is an instant: local time is it in the client's zone.
        client_local  the time is a wall clock without offset: UTC comes from the client's zone. In
                      the fall-back hour a wall time maps to two instants; Spark takes the first
                      (daylight) one, which is kept and flagged, as are spring-forward times that
                      never happen.
        A time that does not parse, or is before MIN_VALID_YEAR, is unusable: with
        fallback_date_from_trip_id the date comes from trip_id, else the row is quarantined.
        """
        parsed = (F.try_to_timestamp("raw_timestamp", F.lit(self.timestamp_settings["format"]))
                  if self.timestamp_settings.get("format") else F.expr("try_cast(raw_timestamp AS TIMESTAMP)"))
        events = (events.withColumn("parsed_timestamp", parsed)
                  .withColumn("timestamp_is_valid", F.col("parsed_timestamp").isNotNull()
                              & (F.year("parsed_timestamp") >= self.MIN_VALID_YEAR)))
        valid = F.col("timestamp_is_valid")
        if self.timestamp_settings["zone"] == "utc":
            utc_timestamp = F.col("parsed_timestamp")
            local_timestamp = F.from_utc_timestamp("parsed_timestamp", F.col("timezone"))
            time_quality = F.lit("ok")
        else:
            local_timestamp = F.col("parsed_timestamp")
            utc_timestamp = F.to_utc_timestamp("parsed_timestamp", F.col("timezone"))
            one_hour_later_in_local_time = F.from_utc_timestamp(utc_timestamp + F.expr("INTERVAL 1 HOUR"),
                                                                F.col("timezone"))
            time_quality = (F.when(one_hour_later_in_local_time == local_timestamp,
                                   "ambiguous_dst_first_occurrence_assumed")
                            .when(F.from_utc_timestamp(utc_timestamp, F.col("timezone")) != local_timestamp,
                                  "nonexistent_local_time")
                            .otherwise("ok"))
        service_date = F.when(valid, F.to_date(local_timestamp))
        time_quality = F.when(valid, time_quality)
        if self.date_fallback:
            trip_date = F.to_date(F.try_to_timestamp(F.regexp_extract("trip_id", self.date_fallback["pattern"], 1),
                                                     F.lit(self.date_fallback["format"])))
            events = events.withColumn("trip_date", trip_date)
            service_date = service_date.otherwise(F.col("trip_date"))
            time_quality = time_quality.otherwise(F.lit(self.FALLBACK_TIME_QUALITY))
        return (events.withColumn("event_ts_utc", F.when(valid, utc_timestamp))
                .withColumn("event_ts_local", F.when(valid, local_timestamp))
                .withColumn("service_date", service_date)
                .withColumn("local_hour", F.hour("event_ts_local"))
                .withColumn("time_quality", time_quality))

    def build_quarantine_reason(self):
        """The first reason, in a fixed order, that makes a row unusable; null for a usable row."""
        time_is_unusable = ~F.col("timestamp_is_valid")
        if self.date_fallback:
            time_is_unusable = time_is_unusable & F.col("trip_date").isNull()
        reasons = ([(F.col("source_event_id").isNull(), "unparseable_or_missing_event_id")]
                   if list(self.cleansing["event_key"]["columns"]) == ["source_event_id"] else [])
        reasons += [
            (F.col("timezone").isNull(), "unknown_client"),
            (F.col("route_is_known").isNull(), "unknown_route"),
            (F.col("vehicle_id").isNull(), "vehicle_id_not_numeric"),
            (time_is_unusable, "no_valid_time_or_trip_date" if self.date_fallback else "unparseable_timestamp"),
            (F.col("boardings").isNull() | F.col("alightings").isNull(), "counts_not_numeric"),
            ((F.col("boardings") < 0) | (F.col("alightings") < 0), "negative_counts"),
            (F.col("stop_id").isNull(),
             "stop_missing_and_not_inferable" if "infer_from_gps" in self.stop_id_fixes else "stop_missing"),
            (F.col("stop_sequence").isNull(), "unknown_stop"),
            (F.col("stop_route_id") != F.col("route_id"), "stop_not_on_route"),
        ]
        quarantine_reason = F.when(reasons[0][0], reasons[0][1])
        for condition, reason in reasons[1:]:
            quarantine_reason = quarantine_reason.when(condition, reason)
        return quarantine_reason

    def build_output_columns(self, available_columns: List[str]) -> list:
        """The stop_event columns of a clean row, the flags its checks read, and file metadata."""
        key_settings = self.cleansing["event_key"]
        key_parts = [F.date_format(column, self.KEY_TIME_FORMAT) if column in ("event_ts_local", "event_ts_utc")
                     else F.col(column) for column in key_settings["columns"]]
        key = F.concat_ws("|", *key_parts)
        if key_settings.get("hash"):
            key = F.sha2(key, 256)
        defaults = {"source_event_id": F.lit(None).cast("string"), "stop_inferred": F.lit(False),
                    "counts_were_text": F.lit(False), "door_id": F.lit(None).cast("string")}
        output_columns = [F.concat(F.lit(key_settings.get("prefix", "")), key).alias("event_key"),
                          F.lit(self.source.name).alias("source_system")]
        for column in ("source_event_id", "client_code", "vehicle_id", "route_id", "trip_id", "stop_id",
                       "stop_sequence", "event_ts_utc", "event_ts_local", "service_date", "local_hour", "boardings",
                       "alightings", "time_quality", "stop_inferred", "counts_were_text", "door_id"):
            output_columns.append(F.col(column) if column in available_columns else defaults[column].alias(column))
        if "stop_name" in self.columns:
            output_columns.append((F.col("stop_name") != F.col("reference_stop_name")).alias("stop_name_mismatch"))
        output_columns += [column for column in ("trip_date", "stop_code_padded") if column in available_columns]
        return output_columns + list(self.METADATA_COLUMNS)

    def metadata_columns(self) -> list:
        """The raw metadata columns cleaning reads: arrival date, load time and, for a source whose
        rows carry no client, the client raw took from the file name."""
        return list(self.METADATA_COLUMNS) + (["_client_code"] if self.source.client_from_file_prefix else [])

    def record_source_checks(self, quality_log: QualityCheckRecorder, clean_events: DataFrame) -> None:
        """Record what this feed's config makes checkable: each fix it applied, local-time flags,
        stop name differences and reused source ids."""
        checks = []   # (check name, rows, details): only those this feed's config enables
        if self.source.format == "json_lines":
            checks.append(("counts_sent_as_text", "counts_were_text", "type drift, values cast safely"))
        if self.date_fallback:
            checks += [(self.FALLBACK_TIME_QUALITY, f"time_quality = '{self.FALLBACK_TIME_QUALITY}'",
                        "unusable timestamp: date from trip_id, hour unknown"),
                       ("trip_date_mismatch", "time_quality = 'ok' AND service_date != trip_date",
                        "local date differs from trip_id date")]
        if "pad_to" in self.stop_id_fixes:
            checks.append(("stop_code_missing_leading_zero", "stop_code_padded",
                           f"left-padded to {self.stop_id_fixes['pad_to']} characters"))
        if "infer_from_gps" in self.stop_id_fixes:
            checks.append(("stop_inferred_from_gps", "stop_inferred",
                           f"nearest stop on route within {self.settings.max_stop_distance_meters:.0f} m"))
        if self.timestamp_settings["zone"] == "client_local":
            checks += [("ambiguous_dst_local_time", "time_quality = 'ambiguous_dst_first_occurrence_assumed'",
                        "fall-back hour; first occurrence assumed"),
                       ("nonexistent_local_time", "time_quality = 'nonexistent_local_time'", "")]
        if "stop_name" in self.columns:
            checks.append(("stop_name_mismatch", "stop_name_mismatch", "name differs from reference"))
        for check_name, flagged_rows, details in checks:
            quality_log.record_check(check_name, "warn", clean_events.where(flagged_rows).count(), details)
        if "source_event_id" in self.columns and list(self.cleansing["event_key"]["columns"]) != ["source_event_id"]:
            reused_source_ids = (clean_events.groupBy("source_event_id")
                                 .agg(F.countDistinct("event_key").alias("visit_count"))
                                 .where("visit_count > 1").count())
            quality_log.record_check("source_event_id_reused", "warn", reused_source_ids,
                                     "same source id on different visits; not used as the key")
