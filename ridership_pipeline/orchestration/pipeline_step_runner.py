"""Runs one named pipeline step, or the full pipeline in order.

Every Databricks job task calls run_step with its step name (resources/generated_jobs.yml and
databricks.yml). Each step is logged with
its duration (Databricks keeps every task run, its duration and cost in the system tables).
A failing step is logged and re-raised as a PipelineError that names the step,
so the job run fails at the right task and the message says where to look. Errors are never
swallowed.

The full pipeline is the full_run job of pipeline_config.yml, in the same order: a
raw_<source> and a cleansed_<source> step for every source (reference sources first, since
cleansing events looks up the dimensions; raw to cleansed is one-to-one), then the
transformation job's steps (integrity_gate, curated, curated_checks, results). In production the same
steps run as the jobs of the jobs section: one ingestion job per source and the
transformation job. Every step first checks the platform admin's catalogs, schemas and
volume exist, and creates the audit tables if they are missing.
"""
import logging
import time
from typing import Optional, Tuple
from pyspark.sql import SparkSession
from ridership_pipeline.ingestion.raw_ingestion import RawIngestion
from ridership_pipeline.data_quality.curated_quality_checks import CuratedQualityChecks
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.transformation.curated_table_builder import CuratedTableBuilder
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.reporting.results_report import ResultsReport
from ridership_pipeline.ingestion.cleansed_event_builder import CleansedEventBuilder
from ridership_pipeline.ingestion.cleansed_reference_builder import CleansedReferenceBuilder

logger = logging.getLogger(__name__)


class PipelineStepRunner:
    OTHER_STEPS = ("freshness", "close_month", "results", "teardown")

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the runner to a Spark session and settings, and pin the two session settings it relies on.

        All time arithmetic in the pipeline assumes the session time zone is UTC. Cleansing expects a
        malformed value (an empty date, text in a count) to cast to NULL so it can flag or quarantine the
        row; serverless Databricks turns ANSI mode on, which fails the whole step instead.
        """
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.ansi.enabled", "false")
        self.spark = spark
        self.settings = settings

    def full_pipeline_steps(self) -> Tuple[str, ...]:
        """Every step of the full_run job in order: each source's raw and cleansed steps, then the transformation."""
        job_settings = self.settings.CONFIG["jobs"]
        sources = self.settings.sources_of_type("reference") + self.settings.sources_of_type("event")
        steps = []
        for job_key in job_settings["full_run"]["runs_jobs"]:
            tasks = job_settings[job_key]["tasks"]
            if job_settings[job_key].get("one_job_per_source"):
                steps += [f"{task}_{source.name}" for source in sources for task in tasks]
            else:
                steps += tasks
        return tuple(steps)

    def run_step(self, step_name: str, month: Optional[str] = None, as_of_date: Optional[str] = None) -> None:
        """Run one step by name.

        Args:
            step_name: one of full_pipeline_steps() or OTHER_STEPS.
            month: YYYY-MM, required by close_month.
            as_of_date: YYYY-MM-DD, optional for freshness (default: today in each client's time zone).

        Raises:
            ValueError: if the step name is unknown or a required argument is missing.
            PipelineError: if the step fails; the message names the step and the cause.
        """
        known_steps = tuple(dict.fromkeys(self.full_pipeline_steps() + self.OTHER_STEPS))
        if step_name not in known_steps:
            raise ValueError(f"Unknown step '{step_name}'; expected one of {', '.join(known_steps)}")
        if step_name == "close_month" and not month:
            raise ValueError("Step close_month needs a month, for example 2026-11")

        spark, settings = self.spark, self.settings
        logger.info("Step %s started (run %s, environment %s)", step_name, settings.run_id, settings.environment)
        started_at = time.time()
        try:
            if step_name != "teardown":
                # Every step checks the platform objects and creates the audit tables if they are
                # missing (seconds), so no job depends on another job having run first.
                DeltaTableStore(spark, settings).check_platform_objects_and_create_audit_tables()
            if step_name.startswith("raw_"):
                source = settings.source(step_name[len("raw_"):])
                if source.type == "event":
                    RawIngestion(spark, settings).ingest_event_source(source.name)
                else:
                    RawIngestion(spark, settings).ingest_changed_reference_files(source.name)
            elif step_name.startswith("cleansed_"):
                source = settings.source(step_name[len("cleansed_"):])
                if source.type == "event":
                    CleansedEventBuilder(spark, settings).build_cleansed_event_source(source.name)
                else:
                    CleansedReferenceBuilder(spark, settings).build_reference_table(source.name)
            elif step_name == "integrity_gate":
                CuratedQualityChecks(spark, settings).check_cleansed_tables_before_curated()
            elif step_name == "curated":
                CuratedTableBuilder(spark, settings).build_curated_tables()
            elif step_name == "curated_checks":
                CuratedQualityChecks(spark, settings).check_curated_reconciliation()
            elif step_name == "freshness":
                CuratedQualityChecks(spark, settings).check_yesterday_data_freshness(as_of_date or None)
            elif step_name == "close_month":
                CuratedTableBuilder(spark, settings).close_billing_month(month)
            elif step_name == "results":
                ResultsReport(spark, settings).write_results_summary()
            elif step_name == "teardown":
                # Only the GitHub teardown action calls this, after the target name is typed to confirm.
                DeltaTableStore(spark, settings).drop_pipeline_tables()
        except PipelineError as error:
            logger.error("Step %s failed after %.0fs: %s", step_name, time.time() - started_at, error)
            step_error = error if error.step_name else PipelineError(str(error), step_name=step_name,
                                                                     suggested_action=error.suggested_action)
            if step_error is error:
                raise
            raise step_error from error
        except ValueError as error:
            logger.error("Step %s rejected its input: %s", step_name, error)
            step_error = PipelineError(f"Invalid input: {error}", step_name=step_name,
                                       suggested_action="correct the job parameter or the source data named above")
            raise step_error from error
        except Exception as error:
            logger.exception("Step %s failed after %.0fs with an unexpected error", step_name,
                             time.time() - started_at)
            step_error = PipelineError(f"Unexpected {type(error).__name__}: {error}", step_name=step_name,
                                       suggested_action="see the stack trace in the task output; "
                                                        "every step is safe to re-run once fixed")
            raise step_error from error
        logger.info("Step %s finished in %.0fs", step_name, time.time() - started_at)
