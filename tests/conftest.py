import os
import sys
import time

import pytest

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, PROJECT_ROOT)

from ridership_pipeline.common.pipeline_settings import PipelineSettings  # noqa: E402
from ridership_pipeline.common.platform_setup_statements import PlatformSetupStatements  # noqa: E402


def create_platform_objects(spark, settings):
    """Play the platform admin: create the schemas the pipeline expects (it creates only tables)."""
    for statement in PlatformSetupStatements(settings).build_statements():
        spark.sql(statement)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """A small Spark + Delta session for the unit tests, in UTC like Databricks. It has no Unity Catalog,
    so the tests use PipelineSettings with uses_unity_catalog False (one schema per layer and schema)."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ["TZ"] = "UTC"      # collected timestamps are converted to the process time zone
    time.tzset()
    builder = (SparkSession.builder.appName("tt-tests").master("local[2]")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "2g"))
    spark_session = configure_spark_with_delta_pip(builder).getOrCreate()
    spark_session.sparkContext.setLogLevel("ERROR")
    yield spark_session
    spark_session.stop()


@pytest.fixture(scope="session")
def unit_test_settings():
    return PipelineSettings(data_root="/not/used/by/unit/tests")


@pytest.fixture(scope="session")
def reference_tables(spark):
    """Small clients, routes and stops tables shaped like the real reference files."""
    clients = spark.createDataFrame(
        [("RVU", "Riverton University", "America/Denver", "shuttleops"),
         ("HHS", "Harbor Health System", "America/Los_Angeles", "shuttleops"),
         ("CCT", "Cedar County Transit", "America/Chicago", "ridelink")],
        "client_code string, client_name string, timezone string, source_system string")
    routes = spark.createDataFrame(
        [("RVU", "R1", "Campus Loop"), ("CCT", "C1", "Route 1 - Downtown"), ("CCT", "C9", "Night Owl")],
        "client_code string, route_id string, route_name string")
    stops = spark.createDataFrame(
        [("RVU", "S-01", "Campus Stop 1", 40.013047, -105.2804, "R1", 1),
         ("RVU", "S-02", "Campus Stop 2", 40.017505, -105.260594, "R1", 2),
         ("CCT", "0754", "Route Stop 1", 41.987112, -91.662067, "C1", 1),
         ("CCT", "0859", "Route Stop 4", 41.967243, -91.681333, "C1", 4),
         ("CCT", "0242", "Night Stop 1", 41.986256, -91.673093, "C9", 1)],
        "client_code string, stop_id string, stop_name string, latitude double, longitude double, "
        "route_id string, stop_sequence int")
    return clients, routes, stops
