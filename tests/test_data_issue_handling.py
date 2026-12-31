"""Unit tests: one per data issue found in the sample, each on a few hand-made rows."""
import dataclasses
import datetime as dt
import json

import pytest
from pyspark.sql import functions as F

from conftest import create_platform_objects
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.transformation.curated_table_builder import CuratedTableBuilder
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.ingestion.raw_ingestion import RawIngestion
from ridership_pipeline.ingestion.cleansed_event_builder import CleansedEventBuilder
from ridership_pipeline.ingestion.stop_event_cleanser import StopEventCleanser
from ridership_pipeline.ingestion.cleansed_reference_builder import CleansedReferenceBuilder

ARRIVAL_DATE = dt.date(2026, 11, 3)


def shuttleops_bronze_rows(spark, events):
    rows = [(json.dumps(event), ARRIVAL_DATE, dt.datetime(2026, 11, 3, 6)) for event in events]
    return spark.createDataFrame(rows, "value string, _arrival_date date, _ingested_at timestamp")


def ridelink_bronze_rows(spark, csv_rows, file_name="RideLink_APC_Export_20261103.csv", source=None):
    """RideLink raw rows exactly as raw loading writes them: the client comes from the file name."""
    schema = ("RecordID string, VehNum string, RouteName string, RunNo string, StopCode string, StopName string, "
              "ActivityDateTime string, OnCount string, OffCount string, file_path string")
    file_path = f"/x/landing/ridelink/{ARRIVAL_DATE}/{file_name}"
    rows = spark.createDataFrame([row + (file_path,) for row in csv_rows], schema)
    return (RawIngestion(spark, PipelineSettings(data_root="/not/used"))
            .add_file_metadata_columns(rows, source or PipelineSettings.SOURCES["ridelink"], F.col("file_path"))
            .drop("file_path"))


def shuttleops_event(**changed_fields):
    event = {"event_id": "e1", "client_code": "RVU", "vehicle_id": 101, "trip_id": "R1-20261102-001",
             "route_id": "R1", "stop_id": "S-01", "event_ts": "2026-11-02T15:00:00.000Z",
             "boardings": 3, "alightings": 1, "gps": None}
    event.update(changed_fields)
    return event


@pytest.fixture(scope="module")
def shuttleops(spark, unit_test_settings):
    return StopEventCleanser(spark, unit_test_settings, unit_test_settings.source("shuttleops"))


@pytest.fixture(scope="module")
def ridelink(spark, unit_test_settings):
    return StopEventCleanser(spark, unit_test_settings, unit_test_settings.source("ridelink"))


def test_counts_sent_as_text_are_cast_and_flagged(spark, shuttleops, reference_tables):
    clean, quarantined = shuttleops.clean_events(
        shuttleops_bronze_rows(spark, [shuttleops_event(boardings="7")]), *reference_tables)
    event = clean.collect()[0]
    assert (event.boardings, event.counts_were_text, quarantined.count()) == (7, True, 0)


def test_new_payload_field_is_accepted(spark, shuttleops, reference_tables):
    clean, quarantined = shuttleops.clean_events(
        shuttleops_bronze_rows(spark, [shuttleops_event(door_id="rear", brand_new_field=1)]), *reference_tables)
    assert clean.collect()[0].door_id == "rear" and quarantined.count() == 0


def test_epoch_timestamp_keeps_row_with_date_from_trip(spark, shuttleops, reference_tables):
    clean, _ = shuttleops.clean_events(
        shuttleops_bronze_rows(spark, [shuttleops_event(event_ts="1970-01-01T00:00:00.000Z")]), *reference_tables)
    event = clean.collect()[0]
    assert event.service_date == dt.date(2026, 11, 2)
    assert event.local_hour is None and event.event_ts_utc is None
    assert event.time_quality == "invalid_timestamp_date_from_trip"


def test_utc_converted_to_client_local_time(spark, shuttleops, reference_tables):
    # 2026-11-02 05:30 UTC is 2026-11-01 22:30 in Denver (MST, after daylight saving ended)
    clean, _ = shuttleops.clean_events(shuttleops_bronze_rows(spark, [shuttleops_event(
        event_ts="2026-11-02T05:30:00.000Z", trip_id="R1-20261101-040")]), *reference_tables)
    event = clean.collect()[0]
    assert (event.service_date, event.local_hour) == (dt.date(2026, 11, 1), 22)


def test_missing_stop_inferred_from_gps_only_when_close(spark, shuttleops, reference_tables):
    near_stop = shuttleops_event(event_id="near", stop_id=None, gps={"lat": 40.01310, "lon": -105.28035})
    far_from_stops = shuttleops_event(event_id="far", stop_id=None, gps={"lat": 40.10, "lon": -105.10})
    clean, quarantined = shuttleops.clean_events(
        shuttleops_bronze_rows(spark, [near_stop, far_from_stops]), *reference_tables)
    assert [(event.source_event_id, event.stop_id, event.stop_inferred) for event in clean.collect()] \
        == [("near", "S-01", True)]
    assert quarantined.collect()[0].reason == "stop_missing_and_not_inferable"


@pytest.mark.parametrize("bad_fields,expected_reason", [
    ({"route_id": "R9"}, "unknown_route"),
    ({"client_code": "XXX"}, "unknown_client"),
    ({"boardings": "three"}, "counts_not_numeric"),
    ({"alightings": -2}, "negative_counts"),
])
def test_unusable_rows_are_quarantined_not_dropped(spark, shuttleops, reference_tables, bad_fields, expected_reason):
    clean, quarantined = shuttleops.clean_events(
        shuttleops_bronze_rows(spark, [shuttleops_event(**bad_fields)]), *reference_tables)
    assert clean.count() == 0 and quarantined.collect()[0].reason == expected_reason


def test_ridelink_identity_ignores_record_id(spark, ridelink, reference_tables):
    csv_rows = [  # the same visit re-issued under a new RecordID, and one RecordID reused for another visit
        ("100", "110", "Route 1 - Downtown", "003", "859", "Route Stop 4", "11/03/2026 07:11:41 AM", "4", "1"),
        ("200", "110", "Route 1 - Downtown", "003", "0859", "Route Stop 4", "11/03/2026 07:11:41 AM", "4", "1"),
        ("100", "110", "Route 1 - Downtown", "004", "0754", "Route Stop 1", "11/03/2026 07:40:00 AM", "2", "0"),
    ]
    clean, _ = ridelink.clean_events(ridelink_bronze_rows(spark, csv_rows), *reference_tables)
    assert clean.select("event_key").distinct().count() == 2      # 3 rows, 2 real visits
    assert clean.where("stop_code_padded").count() == 1
    assert clean.where("stop_id = '0859'").count() == 2


def test_ridelink_fall_back_hour_flagged_first_occurrence(spark, ridelink, reference_tables):
    csv_rows = [("1", "111", "Night Owl", "005", "0242", "Night Stop 1", "11/01/2026 01:04:04 AM", "0", "0"),
                ("2", "111", "Night Owl", "007", "0242", "Night Stop 1", "11/01/2026 02:34:10 AM", "0", "0")]
    clean, _ = ridelink.clean_events(ridelink_bronze_rows(spark, csv_rows), *reference_tables)
    visits = {visit.source_event_id: visit for visit in clean.collect()}
    assert visits["1"].time_quality == "ambiguous_dst_first_occurrence_assumed"
    assert visits["1"].event_ts_utc == dt.datetime(2026, 11, 1, 6, 4, 4)     # CDT (UTC-5)
    assert visits["2"].time_quality == "ok"
    assert visits["2"].event_ts_utc == dt.datetime(2026, 11, 1, 8, 34, 10)   # CST (UTC-6)


def test_ridelink_client_comes_from_file_name_never_from_every_client(spark, reference_tables):
    # A second RideLink client (MTR) with the same route and stop names: each row must belong
    # to one client only, and a file of an unknown client must not be billed to anyone.
    clients, routes, stops = reference_tables
    clients = clients.union(spark.createDataFrame(
        [("MTR", "Metro Rides", "America/Chicago", "ridelink")], clients.schema))
    routes = routes.union(spark.createDataFrame([("MTR", "M1", "Route 1 - Downtown")], routes.schema))
    stops = stops.union(spark.createDataFrame(
        [("MTR", "0754", "Route Stop 1", 41.9, -91.6, "M1", 1)], stops.schema))
    ridelink_two_clients = dataclasses.replace(
        PipelineSettings.SOURCES["ridelink"],
        client_from_file_prefix={"RideLink_APC_Export_": "CCT", "Metro_APC_": "MTR"})
    two_client_settings = PipelineSettings(
        data_root="/not/used", sources={**PipelineSettings.SOURCES, "ridelink": ridelink_two_clients})
    cleanser_two_clients = StopEventCleanser(spark, two_client_settings, ridelink_two_clients)
    visit = [("1", "110", "Route 1 - Downtown", "003", "0754", "Route Stop 1", "11/03/2026 07:11:41 AM", "4", "1")]
    bronze_rows = (ridelink_bronze_rows(spark, visit, source=ridelink_two_clients)
                   .union(ridelink_bronze_rows(spark, visit, "Metro_APC_20261103.csv", ridelink_two_clients))
                   .union(ridelink_bronze_rows(spark, visit, "Unknown_Export_20261103.csv", ridelink_two_clients)))
    clean, quarantined = cleanser_two_clients.clean_events(bronze_rows, clients, routes, stops)
    assert sorted((visit.client_code, visit.route_id) for visit in clean.collect()) == [("CCT", "C1"), ("MTR", "M1")]
    assert [row.reason for row in quarantined.collect()] == ["unknown_client"]


def test_badge_taps_are_incremental_and_a_resent_tap_is_stored_once(spark):
    settings = PipelineSettings(data_root="/not/used", environment="badges")
    create_platform_objects(spark, settings)
    DeltaTableStore(spark, settings).check_platform_objects_and_create_audit_tables()
    spark.createDataFrame([("RVU", "America/Denver")], "client_code string, timezone string") \
        .write.format("delta").mode("overwrite").saveAsTable(settings.table_name("cleansed", "reference", "dim_client"))
    raw_table = settings.table_name("raw", "badge_taps", "badge_taps")
    schema = ("tap_id string, client_code string, badge_id string, rider_email string, affiliation string, "
              "vehicle_id string, tap_ts string, _arrival_date date, _ingested_at timestamp")
    first_tap = ("t1", "RVU", "B1", "s1@riverton.edu", "student", "101", "2026-10-26T12:04:38Z")
    silver = CleansedEventBuilder(spark, settings)    # badge taps through the generic cleansed step
    spark.createDataFrame([first_tap + (ARRIVAL_DATE, dt.datetime(2026, 11, 3, 6))], schema) \
        .write.format("delta").mode("append").saveAsTable(raw_table)
    silver.build_cleansed_event_source("badge_taps")
    second_batch = [("t9",) + first_tap[1:] + (ARRIVAL_DATE, dt.datetime(2026, 11, 4, 6)),   # same tap, new tap_id
                    ("t2", "RVU", "B2", "s2@riverton.edu", "staff", "102", "2026-10-27T08:00:00Z",
                     ARRIVAL_DATE, dt.datetime(2026, 11, 4, 6))]
    spark.createDataFrame(second_batch, schema).write.format("delta").mode("append").saveAsTable(raw_table)
    silver.build_cleansed_event_source("badge_taps")
    silver.build_cleansed_event_source("badge_taps")   # nothing new: changes nothing
    stored_taps = spark.table(settings.table_name("cleansed", "badge_taps", "badge_tap")).collect()
    assert sorted(tap.badge_id for tap in stored_taps) == ["B1", "B2"]


def test_vehicle_capacity_history(spark, unit_test_settings):
    schema = ("client_code string, vehicle_id int, make_model string, seated_capacity int, standing_capacity int, "
              "wheelchair_positions int, in_service boolean, snapshot_date date")
    first_snapshot, second_snapshot = dt.date(2026, 10, 26), dt.date(2026, 11, 2)
    snapshots = spark.createDataFrame([
        ("RVU", 104, "Ford E-450", 30, 0, 2, True, first_snapshot),
        ("RVU", 104, "Ford E-450", 24, 0, 4, True, second_snapshot),
        ("RVU", 101, "Glaval", 24, 0, 2, True, first_snapshot),
        ("RVU", 101, "Glaval", 24, 0, 2, True, second_snapshot),
        ("RVU", 112, "Proterra", 36, 10, 2, True, second_snapshot)], schema)
    history = {(version.vehicle_id, version.valid_from): version for version in
               CleansedReferenceBuilder(spark, unit_test_settings).build_snapshot_history(
                   unit_test_settings.source("vehicles"), snapshots).collect()}
    assert history[(104, dt.date(1900, 1, 1))].seated_capacity == 30
    assert history[(104, dt.date(1900, 1, 1))].valid_to == second_snapshot
    assert history[(104, second_snapshot)].seated_capacity == 24 and history[(104, second_snapshot)].is_current
    assert len([key for key in history if key[0] == 101]) == 1     # unchanged vehicle: one version
    assert (112, second_snapshot) in history                       # added later: valid from its first snapshot


def test_trip_load_uses_capacity_of_the_day_and_floors_counter_errors(spark, unit_test_settings, reference_tables):
    _, _, stops = reference_tables
    stop_events = spark.createDataFrame([
        ("RVU", 104, "R1", "t1", "S-01", 1, None, dt.date(2026, 10, 30), 20, 0, "ok", False),
        ("RVU", 104, "R1", "t1", "S-02", 2, None, dt.date(2026, 10, 30), 13, 2, "ok", False),
        ("RVU", 104, "R1", "t2", "S-01", 1, None, dt.date(2026, 11, 3), 1, 0, "ok", False),
        ("RVU", 104, "R1", "t2", "S-02", 2, None, dt.date(2026, 11, 3), 0, 4, "ok", False),
    ], "client_code string, vehicle_id int, route_id string, trip_id string, stop_id string, stop_sequence int, "
       "event_ts_utc timestamp, service_date date, boardings int, alightings int, time_quality string, "
       "stop_inferred boolean")
    vehicle_history = spark.createDataFrame([
        ("RVU", 104, 30, dt.date(1900, 1, 1), dt.date(2026, 11, 2)),
        ("RVU", 104, 24, dt.date(2026, 11, 2), dt.date(9999, 12, 31))],
        "client_code string, vehicle_id int, total_capacity int, valid_from date, valid_to date")
    loads = {(visit.trip_id, visit.stop_id): visit for visit in CuratedTableBuilder(spark, unit_test_settings)
             .calculate_trip_passenger_loads(stop_events, vehicle_history, stops).collect()}
    assert (loads[("t1", "S-02")].load, loads[("t1", "S-02")].total_capacity) == (31, 30)   # old capacity
    assert loads[("t1", "S-02")].over_capacity and loads[("t1", "S-02")].occupancy_pct == 103.33  # not capped
    assert loads[("t2", "S-02")].total_capacity == 24                                       # new capacity
    assert (loads[("t2", "S-02")].raw_load, loads[("t2", "S-02")].load) == (-3, 0)          # floored, raw kept


def test_merge_is_idempotent_and_keeps_first_arrival(spark):
    table_store = DeltaTableStore(spark, PipelineSettings(data_root="/not/used"))
    test_table = "default.merge_test"
    schema = "event_key string, payload_hash string, boardings int, first_arrival_date date"
    first_delivery = spark.createDataFrame([("k1", "h1", 3, dt.date(2026, 11, 1))], schema)
    second_delivery = spark.createDataFrame([("k1", "h1", 3, dt.date(2026, 11, 5)),
                                             ("k2", "h2", 1, dt.date(2026, 11, 5))], schema)
    for delivery in (first_delivery, first_delivery, second_delivery, second_delivery):
        table_store.upsert_changed_rows(delivery, test_table, ["event_key"], change_detection_column="payload_hash",
                                        columns_never_updated=["first_arrival_date"])
    stored = {row.event_key: row for row in spark.table(test_table).collect()}
    assert len(stored) == 2 and stored["k1"].first_arrival_date == dt.date(2026, 11, 1)
    spark.sql(f"DROP TABLE {test_table}")
