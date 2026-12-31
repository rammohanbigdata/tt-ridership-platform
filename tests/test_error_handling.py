"""Error handling: wrong inputs fail at once with a message that names the problem and the fix."""
import datetime as dt
import fnmatch
import os

import pytest

from conftest import create_platform_objects
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.platform_setup_statements import PlatformSetupStatements
from ridership_pipeline.data_quality.curated_quality_checks import CuratedQualityChecks
from ridership_pipeline.data_quality.quality_check_recorder import QualityCheckRecorder
from ridership_pipeline.transformation.curated_table_builder import CuratedTableBuilder
from ridership_pipeline.common.pipeline_config_loader import PipelineConfigLoader
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.orchestration.pipeline_step_runner import PipelineStepRunner
from ridership_pipeline.common.pipeline_settings import PipelineSettings


@pytest.mark.parametrize("bad_settings,expected_message", [
    ({"environment": "dev; DROP"}, "environment"),
    ({"run_id": "x' OR '1'='1"}, "run_id"),
    ({"max_quarantine_percent": 150}, "max_quarantine_percent"),
])
def test_invalid_settings_are_rejected_when_created(bad_settings, expected_message):
    with pytest.raises(ValueError, match=expected_message):
        PipelineSettings(data_root="/data", **bad_settings)


def test_table_names_use_a_catalog_per_layer():
    per_layer = PipelineSettings(environment="prod", uses_unity_catalog=True)
    local = PipelineSettings(data_root="/data", environment="prod")
    assert per_layer.table_name("cleansed", "ridership", "fact_stop_event") == "cleansed_prod.ridership.fact_stop_event"
    assert local.table_name("raw", "shuttleops", "shuttleops") == "raw_prod_shuttleops.shuttleops"
    assert per_layer.data_root == "/Volumes/raw_prod/landing/files"
    assert ("raw", "badge_taps") in local.all_schemas() and ("curated", "audit") in local.all_schemas()


def test_full_run_starts_with_the_reference_sources(spark):
    full_run_steps = PipelineStepRunner(spark, PipelineSettings(data_root="/data")).full_pipeline_steps()
    assert full_run_steps[:2] == ("raw_clients", "cleansed_clients")


def test_a_step_never_creates_schemas_and_names_what_is_missing(spark):
    settings = PipelineSettings(data_root="/data", environment="noplatform")
    with pytest.raises(PipelineError, match=r"Platform objects do not exist: raw_noplatform_landing.*platform-sql"):
        PipelineStepRunner(spark, settings).run_step("raw_clients")
    assert not spark.catalog.databaseExists("raw_noplatform_landing")


def test_platform_statements_give_the_pipeline_only_what_it_needs():
    settings = PipelineSettings(environment="prod", uses_unity_catalog=True)
    statements = PlatformSetupStatements(settings).build_statements("tt-pipeline-sp", readers="analysts")
    assert statements[:3] == ["CREATE CATALOG IF NOT EXISTS raw_prod", "CREATE CATALOG IF NOT EXISTS cleansed_prod",
                              "CREATE CATALOG IF NOT EXISTS curated_prod"]
    assert "CREATE VOLUME IF NOT EXISTS raw_prod.landing.files" in statements
    assert ("GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA raw_prod.shuttleops TO `tt-pipeline-sp`"
            in statements)
    assert "GRANT READ VOLUME, WRITE VOLUME ON VOLUME raw_prod.landing.files TO `tt-pipeline-sp`" in statements
    assert not any("ALL PRIVILEGES" in statement or "OWNER" in statement for statement in statements)
    reader_grants = [statement for statement in statements if statement.endswith("TO `analysts`")]
    assert reader_grants and not any("badge_taps" in grant or "landing" in grant for grant in reader_grants)
    with pytest.raises(ValueError, match="user email, group name or application ID"):
        PlatformSetupStatements(settings).build_statements("sp` TO `everyone")


def test_unsafe_run_id_is_rejected_when_changed_later():
    settings = PipelineSettings(data_root="/data")
    with pytest.raises(ValueError, match="run_id"):
        settings.run_id = "rerun'; --"


def test_unknown_step_is_rejected(spark):
    with pytest.raises(ValueError, match="Unknown step 'golden'"):
        PipelineStepRunner(spark, PipelineSettings(data_root="/data", environment="err")).run_step("golden")


def test_step_on_missing_tables_says_which_step_to_run_first(spark):
    settings = PipelineSettings(data_root="/data", environment="err")
    create_platform_objects(spark, settings)
    with pytest.raises(PipelineError, match=r"\[step curated\].*dim_vehicle \(written by step 'cleansed_vehicles'\)"):
        PipelineStepRunner(spark, settings).run_step("curated")


def test_close_month_validates_the_month(spark):
    with pytest.raises(ValueError, match="YYYY-MM"):
        CuratedTableBuilder(spark, PipelineSettings(data_root="/data")).close_billing_month("October")


def test_unknown_check_severity_is_rejected(spark, unit_test_settings):
    quality_log = QualityCheckRecorder(spark, unit_test_settings, "cleansed", "test")
    with pytest.raises(ValueError, match="severity 'critical'"):
        quality_log.record_check("some_check", "critical", 1)


def test_settings_take_their_limits_from_the_config_file():
    settings = PipelineSettings(data_root="/data")
    assert settings.max_quarantine_percent == PipelineSettings.CONFIG["data_quality"]["max_quarantine_percent"]
    assert "door_id" in settings.source("shuttleops").fields
    assert [source.name for source in settings.sources_of_type("reference")] == [
        "clients", "routes", "stops", "vehicles", "invoices"]


@pytest.mark.parametrize("config_text,expected_message", [
    ("data_quality: {max_quarantine_percent: 1.0}\n", "max_stop_distance_meters' is missing"),
    ("data_quality: {max_quarantine_percent: 1.0, max_stop_distance_meters: 150, max_typo: 3}\n",
     "max_typo' is not a known setting"),
    ("data_quality: {max_quarantine_percent: lots, max_stop_distance_meters: 150}\n", "must be a number"),
    ("data_quality: [unclosed\n", "not valid YAML"),
])
def test_invalid_config_file_is_rejected(tmp_path, config_text, expected_message):
    valid_config = open(PipelineConfigLoader.DEFAULT_CONFIG_FILE_PATH).read()
    broken_config = valid_config.split("data_quality:")[0] + config_text + "billing:" + valid_config.split("billing:")[1]
    config_file = tmp_path / "pipeline_config.yml"
    config_file.write_text(broken_config)
    with pytest.raises(PipelineError, match=expected_message):
        PipelineConfigLoader(str(config_file)).read_and_validate()


@pytest.mark.parametrize("valid_text,broken_text,expected_message", [
    ('RideLink_APC_Export_: "CCT"', 'RideLink_: "CCT"\n      RideLink_APC_: "MTR"', "two clients"),
    ('RideLink_APC_Export_: "CCT"', 'RideLink_APC_Export_: "C C"', "letters, digits and underscores"),
    ("format: json_lines", "format: xml", "format 'xml'"),
    ("history: snapshot", "history: monthly", "history 'monthly'"),
    ("unique_keys: [[client_code, stop_id]]", "unique_keys: [[client_code, stop_code]]",
     "'stop_code' is not a column"),
    ("raw_table: badge_taps.badge_taps", "raw_table: ridelink.ridelink", "used by more than one source"),
    ("cleansed_table: reference.dim_client",
     "cleansed_table: reference.dim_client\n    client_from_file_prefix: {x: CCT}", "only for event sources"),
    ("cleansed_table: reference.dim_stop", "cleansed_table: dim_stop", "must be <schema>.<table>"),
    ("    raw_table: reference.routes\n", "", "'sources.routes' 'raw_table' is missing"),
    ("cloudFiles.maxFilesPerTrigger: 1000", "maxFilesPerTrigger: 1000", "must map cloudFiles"),
    ("    path: reference/routes\n    file_pattern: routes.csv\n", "", "'sources.routes' 'path' is missing"),
    ("path: reference/routes", "path: reference/stops", "give each source its own folder"),
    ("stop_id: {pad_to: 4}", "stop_id: {pad_to: four}", "cleansing.stop_id may set pad_to"),
    ("        vehicle_id: VehNum\n", "        vehicle_id: VehicleNumber\n", "'VehicleNumber' is not in fields"),
    ("        boardings: OnCount\n", "", "cleansing.columns needs 'boardings'"),
    ("timestamp: {column: event_ts, zone: utc,", "timestamp: {column: event_ts, zone: mars,", "cleansing.timestamp needs"),
    ("        - {check: duplicate_tap_id, key: [tap_id]}\n", "        - {check: duplicate_tap_id}\n",
     "cleansing.deduplicate must list steps"),
    ("duration_warning_minutes: 60\n", "duration_warning_minutes: 120\n", "must be less than its timeout_minutes"),
    ("  on_failure_email_variable: alert_email\n", "", "section 'alerts' must set exactly"),
    ("runs_jobs: [ingestion, transformation]", "runs_jobs: [ingestion, nightly]", "non-empty list of other jobs"),
    ("route_day_capacity: [service_date, client_code]", "route_day_capacity: service_date",
     "'curated_cluster_by' must map curated table names"),
])
def test_invalid_source_definition_is_rejected(tmp_path, valid_text, broken_text, expected_message):
    valid_config = open(PipelineConfigLoader.DEFAULT_CONFIG_FILE_PATH).read()
    assert valid_text in valid_config
    config_file = tmp_path / "pipeline_config.yml"
    config_file.write_text(valid_config.replace(valid_text, broken_text, 1))
    with pytest.raises(PipelineError, match=expected_message):
        PipelineConfigLoader(str(config_file)).read_and_validate()


def test_missing_config_file_names_the_path(tmp_path):
    with pytest.raises(PipelineError, match="does not exist"):
        PipelineConfigLoader(str(tmp_path / "nowhere.yml")).read_and_validate()


VALID_REFERENCE_FILES = {
    "clients.csv": "client_code,client_name,timezone,source_system\n"
                   "RVU,Riverton University,America/Denver,shuttleops\n"
                   "CCT,Cedar County Transit,America/Chicago,ridelink\n",
    "routes.csv": "client_code,route_id,route_name\nRVU,R1,Campus Loop\nCCT,C1,Route 1 - Downtown\n",
    "stops.csv": "client_code,stop_id,stop_name,latitude,longitude,route_id,stop_sequence\n"
                 "RVU,S-01,Campus Stop 1,40.01,-105.28,R1,1\nCCT,0754,Route Stop 1,41.98,-91.66,C1,1\n",
    "vehicles_snapshot_2026-10-26.csv": "client_code,vehicle_id,make_model,seated_capacity,standing_capacity,"
                                        "wheelchair_positions,in_service\nRVU,101,Glaval Titan,24,0,2,True\n",
}


def load_reference_files(spark, tmp_path, **changed_files):
    """Write the reference files (VALID_REFERENCE_FILES, with changed_files replacing some), then run
    each reference source's raw and cleansed steps in a schema of this test's own."""
    settings = PipelineSettings(data_root=str(tmp_path), environment=tmp_path.name)
    for file_name, file_text in {**VALID_REFERENCE_FILES, **changed_files}.items():
        source = next(source for source in settings.sources_of_type("reference")
                      if fnmatch.fnmatch(file_name, source.file_pattern))
        os.makedirs(settings.data_path(source.path), exist_ok=True)
        with open(os.path.join(settings.data_path(source.path), file_name), "w") as reference_file:
            reference_file.write(file_text)
    create_platform_objects(spark, settings)
    runner = PipelineStepRunner(spark, settings)
    for source in settings.sources_of_type("reference"):
        runner.run_step(f"raw_{source.name}")
        runner.run_step(f"cleansed_{source.name}")
    return settings


def reference_check_results(spark, settings, check_name):
    return [(row.status, row.row_count) for row in spark.table(settings.table_name("curated", "audit", "dq_results"))
            .where(f"check_name = '{check_name}'").orderBy("checked_at").collect()]


@pytest.mark.parametrize("changed_files,expected_check", [
    ({"stops.csv": VALID_REFERENCE_FILES["stops.csv"] + "RVU,S-01,Campus Stop 1,40.01,-105.28,R2,1\n"},
     "unique_stops_stop_id"),
    ({"routes.csv": VALID_REFERENCE_FILES["routes.csv"] + "CCT,C2,Route 1 - Downtown\n"},
     "unique_routes_route_name"),
    ({"clients.csv": VALID_REFERENCE_FILES["clients.csv"] + "MTR,Metro Rides,America/Chicago,ridelink\n"},
     "ridelink_clients_have_file_prefix"),
    ({"stops.csv": "client_code,stop_id,stop_name,latitude,longitude,route_id\nRVU,S-01,Stop,40.0,-105.2,R1\n"},
     "stops_fields_present"),
    ({"vehicles_snapshot_2026-10-26.csv": "client_code,vehicle_id,make_model,seated_capacity,standing_capacity,"
                                          "wheelchair_positions,in_service\nRVU,101,Glaval,lots,0,2,True\n"},
     "vehicles_values_castable"),
    ({"stops.csv": VALID_REFERENCE_FILES["stops.csv"].replace("40.01,-105.28", "-105.28,40.01")},
     "stops_coordinates_in_range"),
    ({"vehicles_snapshot_2026-10-26.csv": "client_code,vehicle_id,make_model,seated_capacity,standing_capacity,"
                                          "wheelchair_positions,in_service\nRVU,101,Glaval,0,0,2,True\n"},
     "vehicles_capacity_above_zero"),
])
def test_bad_reference_file_stops_the_run_and_keeps_the_previous_tables(spark, tmp_path, changed_files,
                                                                        expected_check):
    settings = load_reference_files(spark, tmp_path)
    with pytest.raises(PipelineError, match=expected_check):
        load_reference_files(spark, tmp_path, **changed_files)
    assert spark.table(settings.table_name("cleansed", "reference", "dim_stop")).count() == 2
    assert spark.table(settings.table_name("cleansed", "reference", "dim_client")).count() == 2
    assert spark.table(settings.table_name("cleansed", "reference", "dim_vehicle")).first().seated_capacity == 24


def test_client_service_dates_are_optional_and_validated(spark, tmp_path):
    settings = load_reference_files(spark, tmp_path)
    dim_client = spark.table(settings.table_name("cleansed", "reference", "dim_client"))
    assert dim_client.where("service_start_date IS NULL").count() == 2
    with pytest.raises(PipelineError, match="clients_values_castable.*clients_service_dates_in_order"):
        load_reference_files(spark, tmp_path, **{"clients.csv": (
            "client_code,client_name,timezone,source_system,service_start_date,service_end_date\n"
            "RVU,Riverton University,America/Denver,shuttleops,2026-12-01,2026-11-01\n"
            "CCT,Cedar County Transit,America/Chicago,ridelink,soon,\n")})


def test_unchanged_reference_files_are_not_reloaded_and_a_changed_file_is_a_new_version(spark, tmp_path):
    settings = load_reference_files(spark, tmp_path)
    load_reference_files(spark, tmp_path)                       # same files again: nothing new
    stops_bronze = settings.table_name("raw", "reference", "stops")
    assert spark.table(stops_bronze).count() == 2
    assert spark.table(settings.table_name("curated", "audit", "reference_file_versions")).count() == 4   # one per file
    assert reference_check_results(spark, settings, "stops_unchanged") == [("passed", 0)]

    renamed_stop = VALID_REFERENCE_FILES["stops.csv"].replace("Campus Stop 1", "Student Union")
    load_reference_files(spark, tmp_path, **{"stops.csv": renamed_stop})
    assert spark.table(stops_bronze).select("_file_hash").distinct().count() == 2     # both versions kept
    assert {row.stop_name for row in spark.table(settings.table_name("cleansed", "reference", "dim_stop")).collect()} \
        == {"Student Union", "Route Stop 1"}                                          # silver uses the latest


def test_a_dropped_raw_table_reloads_its_files_even_though_the_log_has_them(spark, tmp_path):
    settings = load_reference_files(spark, tmp_path)
    stops_raw = settings.table_name("raw", "reference", "stops")
    spark.sql(f"DROP TABLE {stops_raw}")         # as after a rename in the config
    PipelineStepRunner(spark, settings).run_step("raw_stops")
    assert spark.table(stops_raw).count() == 2


def test_replacing_rows_only_accepts_dates_or_months(spark, unit_test_settings):
    with pytest.raises(ValueError, match="YYYY-MM-DD or YYYY-MM"):
        DeltaTableStore(spark, unit_test_settings).replace_rows_with_values(
            spark.range(1), "default.unused", "service_month", ["2026-10' OR '1'='1"])


def test_closed_invoice_lands_in_bronze_before_finance(spark, tmp_path):
    settings = load_reference_files(spark, tmp_path, **{
        "finance_october_invoice_boardings_closed_2026-11-03.csv":
            "client_code,service_month,billed_boardings,rate_per_boarding,closed_on\n"
            "RVU,2026-10,21494,1.85,2026-11-03\n"})
    raw_invoice = spark.table(settings.table_name("raw", "reference", "invoices")).first()
    logged_file = spark.table(settings.table_name("curated", "audit", "reference_file_versions")) \
        .where("source_name = 'invoices'").first()
    assert raw_invoice.billed_boardings == "21494" and raw_invoice._file_hash == logged_file.file_hash
    assert logged_file.source_file.endswith("finance_october_invoice_boardings_closed_2026-11-03.csv")
    assert spark.table(settings.table_name("cleansed", "reference", "invoice_source")).first().billed_boardings == 21494


def test_freshness_expects_only_clients_in_service(spark):
    settings = PipelineSettings(data_root="/not/used", environment="fresh")
    create_platform_objects(spark, settings)
    DeltaTableStore(spark, settings).check_platform_objects_and_create_audit_tables()
    spark.createDataFrame([
        ("RVU", "America/Denver", None, None),
        ("HHS", "America/Los_Angeles", dt.date(2026, 10, 1), None),
        ("NEW", "America/Chicago", dt.date(2026, 12, 1), None),         # onboarded, not live yet
        ("OLD", "America/Chicago", None, dt.date(2026, 10, 31))],       # contract ended
        "client_code string, timezone string, service_start_date date, service_end_date date") \
        .write.format("delta").mode("overwrite").saveAsTable(settings.table_name("cleansed", "reference", "dim_client"))
    spark.createDataFrame([("RVU", dt.date(2026, 11, 9))], "client_code string, service_date date") \
        .write.format("delta").mode("overwrite") \
        .saveAsTable(settings.table_name("curated", "operations", "route_day_capacity"))
    with pytest.raises(PipelineError, match=r"missing HHS \(2026-11-09\) \|"):   # not NEW, not OLD
        CuratedQualityChecks(spark, settings).check_yesterday_data_freshness("2026-11-10")
