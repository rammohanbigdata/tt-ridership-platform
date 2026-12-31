"""Reads pipeline_config.yml and checks every section and key before the pipeline uses it.

The file holds what is the same in every environment: quality limits, the billing default
and the sources. PipelineSettings loads it once when its module is imported. Reading
returns the values and changes nothing, so a test can read a broken copy safely.
Set the file with the TT_PIPELINE_CONFIG environment variable; default:
ridership_pipeline/config/pipeline_config.yml, next to the code that reads it.
"""
import os
from typing import Dict, Optional, Tuple
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.source_config_validator import SourceConfigValidator
from ridership_pipeline.common.source_definition import SourceDefinition


class PipelineConfigLoader:
    DEFAULT_CONFIG_FILE_PATH = os.environ.get("TT_PIPELINE_CONFIG") or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "pipeline_config.yml")
    NUMBER_SECTIONS = {
        "data_quality": ("max_quarantine_percent", "max_stop_distance_meters"),
        "billing": ("default_rate_per_boarding",),
    }
    SOURCES_SECTION = "sources"     # its keys are source names, checked by SourceConfigValidator
    AUTO_LOADER_SECTION = "auto_loader_options"   # cloudFiles.* option -> value, passed to Auto Loader as is
    CURATED_CLUSTER_BY_SECTION = "curated_cluster_by"   # curated table -> its liquid clustering columns
    JOBS_SECTION = "jobs"                         # every Databricks job: tasks in order, trigger, retries
    ALERTS_SECTION = "alerts"                     # every job's failure email, timeout and duration warning
    ALERT_SETTINGS = ("on_failure_email_variable", "timeout_minutes", "duration_warning_minutes")
    REQUIRED_JOBS = ("ingestion", "transformation", "full_run")
    JOB_SETTINGS = ("description", "one_job_per_source", "tasks", "runs_jobs", "file_arrival", "table_update",
                    "schedule", "max_retries", "parameters", "timeout_minutes", "duration_warning_minutes")
    # raw and cleansed are per-source tasks (raw_<source>, cleansed_<source>), only in a one_job_per_source
    # job. A task may also name a job that has runs_jobs: it starts that job.
    PER_SOURCE_TASKS = ("raw", "cleansed")
    JOB_TASKS = ("integrity_gate", "curated", "curated_checks", "results", "freshness", "close_month", "teardown")

    def __init__(self, config_file_path: Optional[str] = None):
        """Bind the reader to one config file (default: the one next to the code)."""
        self.config_file_path = config_file_path or self.DEFAULT_CONFIG_FILE_PATH

    def read_and_validate(self) -> Tuple[dict, Dict[str, SourceDefinition]]:
        """Read the file, check every section and key, and return (the config, the sources).

        Raises:
            PipelineError: if the file is missing, is not valid YAML, PyYAML is not installed,
                or a section or key is missing, unknown, or has the wrong type. Every
                problem is listed in one error.
        """
        try:
            import yaml
        except ImportError as error:
            raise PipelineError("PyYAML is needed to read pipeline_config.yml",
                                suggested_action="pip install pyyaml (on Databricks: %pip install pyyaml)") from error
        if not os.path.isfile(self.config_file_path):
            raise PipelineError(f"Pipeline config file {self.config_file_path} does not exist",
                                suggested_action="restore ridership_pipeline/config/pipeline_config.yml, "
                                                 "or set TT_PIPELINE_CONFIG to its path")
        try:
            with open(self.config_file_path) as config_file:
                config = yaml.safe_load(config_file) or {}
        except yaml.YAMLError as error:
            raise PipelineError(f"{self.config_file_path} is not valid YAML: {error}") from error

        problems = []
        for section, keys in self.NUMBER_SECTIONS.items():
            values = config.get(section)
            if not isinstance(values, dict):
                problems.append(f"section '{section}' is missing")
                continue
            problems += [f"'{section}.{key}' is missing" for key in keys if key not in values]
            problems += [f"'{section}.{key}' is not a known setting" for key in values if key not in keys]
            problems += [f"'{section}.{key}' must be a number, got {value!r}" for key, value in values.items()
                         if key in keys and (isinstance(value, bool) or not isinstance(value, (int, float)))]
        problems += [f"section '{section}' is not a known section" for section in config
                     if section not in self.NUMBER_SECTIONS and section not in (self.SOURCES_SECTION,
                                                                                self.AUTO_LOADER_SECTION,
                                                                                self.JOBS_SECTION,
                                                                                self.ALERTS_SECTION,
                                                                                self.CURATED_CLUSTER_BY_SECTION)]
        curated_cluster_by = config.get(self.CURATED_CLUSTER_BY_SECTION)
        if (not isinstance(curated_cluster_by, dict)
                or not all(isinstance(table, str) and isinstance(columns, list) and columns
                           and all(isinstance(column, str) and column for column in columns)
                           for table, columns in curated_cluster_by.items())):
            problems.append(f"section '{self.CURATED_CLUSTER_BY_SECTION}' must map curated table names to "
                            f"non-empty lists of columns (use {{}} for none)")
        alerts = config.get(self.ALERTS_SECTION)
        if not isinstance(alerts, dict) or set(alerts) != set(self.ALERT_SETTINGS):
            problems.append(f"section '{self.ALERTS_SECTION}' must set exactly {', '.join(self.ALERT_SETTINGS)}")
        elif not isinstance(alerts["on_failure_email_variable"], str) or not alerts["on_failure_email_variable"]:
            problems.append(f"'{self.ALERTS_SECTION}.on_failure_email_variable' must name a bundle variable")
        else:
            problems += self.find_minutes_problems(self.ALERTS_SECTION, alerts)
        jobs = config.get(self.JOBS_SECTION)
        if not isinstance(jobs, dict):
            problems.append(f"section '{self.JOBS_SECTION}' is missing")
            jobs = {}
        problems += [f"'jobs.{job_name}' is missing" for job_name in self.REQUIRED_JOBS if job_name not in jobs]
        for job_name, job_settings in jobs.items():
            if not isinstance(job_settings, dict):
                problems.append(f"'jobs.{job_name}' must be a mapping of settings")
                continue
            problems += [f"'jobs.{job_name}.{setting}' is not a known setting" for setting in job_settings
                         if setting not in self.JOB_SETTINGS]
            if "runs_jobs" in job_settings:
                runs_jobs = job_settings["runs_jobs"]
                if ("tasks" in job_settings or not isinstance(runs_jobs, list) or not runs_jobs
                        or not all(name in jobs and name != job_name for name in runs_jobs)):
                    problems.append(f"'jobs.{job_name}.runs_jobs' must be a non-empty list of other jobs, "
                                    f"with no tasks of its own")
            else:
                allowed_tasks = (self.PER_SOURCE_TASKS if job_settings.get("one_job_per_source") else
                                 self.JOB_TASKS + tuple(name for name, other in jobs.items()
                                                        if isinstance(other, dict) and "runs_jobs" in other))
                tasks = job_settings.get("tasks")
                if not isinstance(tasks, list) or not tasks or not all(task in allowed_tasks for task in tasks):
                    problems.append(f"'jobs.{job_name}.tasks' must be a non-empty list of: {', '.join(allowed_tasks)}")
            if "file_arrival" in job_settings and not job_settings.get("one_job_per_source"):
                problems.append(f"'jobs.{job_name}.file_arrival' needs one_job_per_source: the trigger watches "
                                f"each source's folder")
            if len([trigger for trigger in ("file_arrival", "table_update", "schedule") if trigger in job_settings]) > 1:
                problems.append(f"'jobs.{job_name}' may have only one of file_arrival, table_update, schedule")
            schedule = job_settings.get("schedule", {})
            if "schedule" in job_settings and (not isinstance(schedule, dict) or "cron" not in schedule
                                               or "timezone" not in schedule):
                problems.append(f"'jobs.{job_name}.schedule' needs cron and timezone")
            problems += self.find_minutes_problems(f"jobs.{job_name}", job_settings)
            retries = job_settings.get("max_retries", 0)
            if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
                problems.append(f"'jobs.{job_name}.max_retries' must be a whole number, 0 or more")
        auto_loader_options = config.get(self.AUTO_LOADER_SECTION)
        if (not isinstance(auto_loader_options, dict)
                or not all(isinstance(option, str) and option.startswith("cloudFiles.")
                           and isinstance(value, (str, int, float, bool)) for option, value in auto_loader_options.items())):
            problems.append(f"section '{self.AUTO_LOADER_SECTION}' must map cloudFiles.* options to values "
                            f"(use {{}} for none)")
        sources, source_problems = SourceConfigValidator().build_source_definitions(
            config.get(self.SOURCES_SECTION))
        problems += source_problems
        if problems:
            raise PipelineError(f"Invalid {self.config_file_path}: " + "; ".join(problems),
                                suggested_action="see Part D, The settings file, in docs/how_to_guide.md")
        return config, sources

    def find_minutes_problems(self, section: str, settings: dict) -> list:
        """Check a section's timeout_minutes and duration_warning_minutes; return what is wrong.

        The duration warning must come before the timeout, or it could never be sent.
        """
        problems = [f"'{section}.{setting}' must be a whole number of minutes, 1 or more"
                    for setting in ("timeout_minutes", "duration_warning_minutes") if setting in settings
                    and (isinstance(settings[setting], bool) or not isinstance(settings[setting], int)
                         or settings[setting] < 1)]
        if (not problems and "timeout_minutes" in settings and "duration_warning_minutes" in settings
                and settings["duration_warning_minutes"] >= settings["timeout_minutes"]):
            problems.append(f"'{section}.duration_warning_minutes' must be less than its timeout_minutes")
        return problems
