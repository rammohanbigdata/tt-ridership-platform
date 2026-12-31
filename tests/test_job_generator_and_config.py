"""Fast tests, no Spark: the jobs generated from the config, and the generic cleansers and their rules."""
import os

from conftest import PROJECT_ROOT
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.orchestration.databricks_job_generator import DatabricksJobGenerator
from ridership_pipeline.ingestion.cleansed_event_builder import CleansedEventBuilder

SETTINGS = PipelineSettings(data_root=".")
JOBS = DatabricksJobGenerator(SETTINGS).build_job_resources()
SOURCE_NAMES = [source.name for source in SETTINGS.sources_of_type("reference") + SETTINGS.sources_of_type("event")]


def test_committed_jobs_file_matches_the_config():
    committed_text = open(os.path.join(PROJECT_ROOT, "resources", "generated_jobs.yml")).read()
    assert committed_text == DatabricksJobGenerator(SETTINGS).build_resource_file_text()


def test_each_source_has_its_own_ingestion_job_watching_its_own_folder():
    for source in SETTINGS.sources_of_type("reference") + SETTINGS.sources_of_type("event"):
        job = JOBS[f"tt_ridership_ingestion_{source.name}"]
        assert [task["task_key"] for task in job["tasks"]] == [f"raw_{source.name}", f"cleansed_{source.name}"]
        assert job["tasks"][1]["depends_on"] == [{"task_key": f"raw_{source.name}"}]
        assert job["trigger"]["file_arrival"]["url"] == "/Volumes/raw_${var.environment}/landing/files/" + source.path + "/"


def test_full_run_only_starts_jobs_so_each_table_keeps_one_writer():
    tasks = {task["task_key"]: task for task in JOBS["tt_ridership_full_run"]["tasks"]}
    assert all(set(task) <= {"task_key", "run_job_task", "depends_on"} for task in tasks.values())
    assert set(tasks) == {f"ingestion_{name}" for name in SOURCE_NAMES} | {"transformation"}
    reference_tasks = {f"ingestion_{source.name}" for source in SETTINGS.sources_of_type("reference")}
    for source in SETTINGS.sources_of_type("event"):
        assert {upstream["task_key"] for upstream in tasks[f"ingestion_{source.name}"]["depends_on"]} \
            == reference_tasks
    assert {upstream["task_key"] for upstream in tasks["transformation"]["depends_on"]} \
        == {f"ingestion_{name}" for name in SOURCE_NAMES}
    assert tasks["transformation"]["run_job_task"]["job_id"] == "${resources.jobs.tt_ridership_transformation.id}"
    assert set(tasks["transformation"]["run_job_task"]["job_parameters"]) == set(
        DatabricksJobGenerator.ENVIRONMENT_PARAMETERS)


def test_every_job_queues_times_out_and_alerts_before_its_timeout():
    for job_name, job in JOBS.items():
        assert job["max_concurrent_runs"] == 1 and job["queue"] == {"enabled": True}, job_name
        assert job["email_notifications"]["on_failure"] == ["${var.alert_email}"], job_name
        assert job["health"]["rules"][0]["value"] < job["timeout_seconds"], job_name


def test_transformation_trigger_watches_what_curated_reads_and_never_rider_data():
    watched = JOBS["tt_ridership_transformation"]["trigger"]["table_update"]["table_names"]
    assert "cleansed_${var.environment}.ridership.shuttleops_stop_event" in watched
    assert "cleansed_${var.environment}.reference.dim_client" in watched
    assert not any("badge" in table for table in watched)


def test_every_event_source_gets_a_generic_cleanser_and_its_rules():
    silver = CleansedEventBuilder(None, SETTINGS)
    for source in SETTINGS.sources_of_type("event"):
        cleanser = silver.create_source_cleanser(source)
        expected = "StopEventCleanser" if source.conforms_to == "stop_event" else "DeduplicatedEventTableBuilder"
        assert type(cleanser).__name__ == expected
    shuttleops = silver.create_source_cleanser(SETTINGS.source("shuttleops"))
    assert set(shuttleops.stop_id_fixes) == {"infer_from_gps"} and shuttleops.date_fallback


def test_no_cleansing_code_is_named_after_a_vendor_or_feed():
    code_folder = os.path.join(PROJECT_ROOT, "ridership_pipeline")
    file_names = [name for _, _, names in os.walk(code_folder) for name in names if name.endswith(".py")]
    feed_names = [source.name.split("_")[0] for source in SETTINGS.sources_of_type("event")]
    assert not [name for name in file_names if any(feed in name for feed in feed_names)]
