"""Builds every Databricks job from the jobs and sources sections of pipeline_config.yml.

Every job is built the same way, and every task runs one pipeline step through the same entry
point (databricks_job_entrypoint.py -> PipelineStepRunner.run_step). Nothing is named here: the jobs section
declares each job's tasks (in order, each running only when the one before it succeeded), its
trigger or schedule and its retries, and the sources section says which feeds exist.
  one_job_per_source  one job per source, tt_ridership_<job>_<source>: its tasks become
                      <task>_<source> (raw_clients -> cleansed_clients). Ingestion is the only
                      layer whose tasks depend on each other, and only within one source.
  runs_jobs           a job that starts other jobs, for example the full run: every source's
                      ingestion job (reference sources first: cleansing events looks up the
                      dimensions), then the transformation job. It runs no step itself, so each
                      table keeps one writer: the jobs it starts run one at a time and queue
                      behind a run their own trigger started, and each run shows in that job's
                      own history.
  any other job       one job, tt_ridership_<job>, with its tasks. The transformation job (the
                      business logic that builds curated from cleansed) is one: it does not
                      depend on any ingestion job, its table_update trigger starts it when a
                      cleansed table it reads changes. Databricks refuses that trigger while a
                      watched table does not exist yet, so the first deploy of an environment
                      leaves it out (include_table_update_trigger=False), runs the pipeline, and
                      deploys again with it.
A task named after a runs_jobs job starts that job (the paused fallback schedule starts the full run).

Every job queues a run that arrives while it is running, has a timeout, and emails the address in
the alerts section's bundle variable when it fails or runs longer than its duration warning (from
the alerts section; a job may set its own timeout_minutes and duration_warning_minutes).

The jobs are written to resources/generated_jobs.yml (python pipeline_cli.py bundle-jobs), which the
bundle includes. Names that depend on the environment use the bundle variable CI/CD fills in,
for example /Volumes/raw_${var.environment}/landing/files/ and cleansed_${var.environment}.ridership.
"""
from typing import Dict, List

from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition


class DatabricksJobGenerator:
    NOTEBOOK_PATH = "../databricks_job_entrypoint.py"    # relative to resources/generated_jobs.yml
    ENVIRONMENT_PARAMETERS = ("environment",)
    LANDING_VOLUME_PATH = "/Volumes/raw_${var.environment}/landing/files/"
    CLEANSED_CATALOG = "cleansed_${var.environment}"

    def __init__(self, settings: PipelineSettings, include_table_update_trigger: bool = True):
        """Bind the definitions to the configured jobs and sources."""
        self.settings = settings
        self.include_table_update_trigger = include_table_update_trigger
        self.job_settings = settings.CONFIG["jobs"]
        self.alert_settings = settings.CONFIG["alerts"]
        self.reference_sources = settings.sources_of_type("reference")
        self.event_sources = settings.sources_of_type("event")

    def build_job_resources(self) -> Dict[str, dict]:
        """Every job, by resource key, as the bundle's resources.jobs mapping expects."""
        jobs = {}
        for job_key, settings in self.job_settings.items():
            if settings.get("one_job_per_source"):
                for source in self.reference_sources + self.event_sources:
                    job_name = self.job_name(job_key, source)
                    jobs[job_name] = self.build_job(job_name, settings, self.build_task_chain(job_key, [], source),
                                                    source)
            else:
                job_name = self.job_name(job_key)
                tasks = (self.build_run_job_tasks(settings["runs_jobs"]) if "runs_jobs" in settings
                         else self.build_task_chain(job_key, []))
                jobs[job_name] = self.build_job(job_name, settings, tasks)
        return jobs

    def job_name(self, job_key: str, source: SourceDefinition = None) -> str:
        """tt_ridership_<job>, or tt_ridership_<job>_<source> for a one_job_per_source job."""
        return f"tt_ridership_{job_key}_{source.name}" if source else f"tt_ridership_{job_key}"

    def build_task_chain(self, job_key: str, first_task_depends_on: List[str],
                         source: SourceDefinition = None) -> List[dict]:
        """One job's tasks in order, each depending on the one before; the first on first_task_depends_on."""
        settings = self.job_settings[job_key]
        task_names = [f"{task}_{source.name}" if source else task for task in settings["tasks"]]
        return [self.build_step_task(task_name, [task_names[position - 1]] if position else first_task_depends_on,
                                     settings.get("max_retries", 0))
                for position, task_name in enumerate(task_names)]

    def build_run_job_tasks(self, job_keys: List[str]) -> List[dict]:
        """One task per job to start, in order: each job starts when the ones before it have finished.

        A one_job_per_source job contributes one task per source, side by side; the event sources'
        jobs wait for the reference sources' jobs, because cleansing events looks up the dimensions.
        The started jobs get this run's environment parameters and keep their own run id and name.
        """
        tasks, previous_tasks = [], []
        for job_key in job_keys:
            if self.job_settings[job_key].get("one_job_per_source"):
                reference_tasks = [self.build_run_job_task(f"{job_key}_{source.name}", self.job_name(job_key, source),
                                                           previous_tasks) for source in self.reference_sources]
                event_tasks = [self.build_run_job_task(f"{job_key}_{source.name}", self.job_name(job_key, source),
                                                       previous_tasks + [task["task_key"] for task in reference_tasks])
                               for source in self.event_sources]
                tasks += reference_tasks + event_tasks
                previous_tasks = [task["task_key"] for task in reference_tasks + event_tasks]
            else:
                tasks.append(self.build_run_job_task(job_key, self.job_name(job_key), previous_tasks))
                previous_tasks = [job_key]
        return tasks

    def build_run_job_task(self, task_key: str, job_name: str, depends_on: List[str]) -> dict:
        """A task that starts another job of this bundle and passes on the environment parameters."""
        task = {"task_key": task_key,
                "run_job_task": {"job_id": "${resources.jobs." + job_name + ".id}",
                                 "job_parameters": {parameter: "{{job.parameters." + parameter + "}}"
                                                    for parameter in self.ENVIRONMENT_PARAMETERS}}}
        if depends_on:
            task["depends_on"] = [{"task_key": upstream} for upstream in depends_on]
        return task

    def build_job(self, job_name: str, settings: dict, tasks: List[dict], source: SourceDefinition = None) -> dict:
        """One job: its tasks, parameters, tags, queue, timeout and alerts, then its trigger or schedule."""
        description = settings.get("description", job_name)
        if source:
            description = description.format(source=source.name, path=source.path)
        alert_email = "${var." + self.alert_settings["on_failure_email_variable"] + "}"
        timeout_minutes = settings.get("timeout_minutes", self.alert_settings["timeout_minutes"])
        warning_minutes = settings.get("duration_warning_minutes", self.alert_settings["duration_warning_minutes"])
        job = {"name": job_name, "description": description, "max_concurrent_runs": 1, "queue": {"enabled": True},
               "timeout_seconds": timeout_minutes * 60,
               "health": {"rules": [{"metric": "RUN_DURATION_SECONDS", "op": "GREATER_THAN",
                                     "value": warning_minutes * 60}]},
               "email_notifications": {"on_failure": [alert_email],
                                       "on_duration_warning_threshold_exceeded": [alert_email]},
               "notification_settings": {"no_alert_for_skipped_runs": True, "no_alert_for_canceled_runs": True},
               "parameters": self.build_job_parameters(settings.get("parameters", [])),
               "tags": {"product": "ridership", "source": source.name if source else "all"}, "tasks": tasks}
        if "file_arrival" in settings:
            job["trigger"] = {"pause_status": "${var.trigger_pause_status}",
                              "file_arrival": {"url": self.LANDING_VOLUME_PATH + source.path.strip("/") + "/",
                                               **settings["file_arrival"]}}
        if "table_update" in settings and self.include_table_update_trigger:
            # The cleansed tables curated reads: every stop-event feed's table and every dimension.
            read_tables = [f"{self.CLEANSED_CATALOG}.{read_source.cleansed_schema}.{read_source.cleansed_table_name}"
                           for read_source in self.event_sources + self.reference_sources
                           if read_source.conforms_to == "stop_event" or read_source.type == "reference"]
            job["trigger"] = {"pause_status": "${var.trigger_pause_status}",
                              "table_update": {"table_names": read_tables, "condition": "ANY_UPDATED",
                                               **settings["table_update"]}}
        if "schedule" in settings:
            schedule = settings["schedule"]
            job["schedule"] = {"quartz_cron_expression": schedule["cron"], "timezone_id": schedule["timezone"]}
            if schedule.get("pause_status_variable"):
                job["schedule"]["pause_status"] = "${var." + schedule["pause_status_variable"] + "}"
        return job

    def build_job_parameters(self, extra_parameters: List[str]) -> List[dict]:
        """The job parameters every task reads, plus the job's own (a new list each time: no YAML aliases)."""
        return ([{"name": "environment", "default": "${var.environment}"},
                 {"name": "run_id", "default": "{{job.run_id}}"}]
                + [{"name": parameter, "default": ""} for parameter in extra_parameters])

    def build_step_task(self, task_name: str, depends_on: List[str] = (), max_retries: int = 0) -> dict:
        """A job task: one pipeline step through databricks_job_entrypoint.py, or, named after a runs_jobs job, that job."""
        if "runs_jobs" in self.job_settings.get(task_name, {}):
            return self.build_run_job_task(task_name, self.job_name(task_name), list(depends_on))
        step_task = {"task_key": task_name,
                     "notebook_task": {"notebook_path": self.NOTEBOOK_PATH,
                                       "base_parameters": {"step": task_name}}}
        if depends_on:
            step_task["depends_on"] = [{"task_key": upstream} for upstream in depends_on]
        if max_retries:
            step_task["max_retries"] = max_retries
            step_task["min_retry_interval_millis"] = 60000
        return step_task

    def build_resource_file_text(self) -> str:
        """The jobs as bundle resource file text, with a header saying how it was made."""
        import yaml

        header = ("# Generated by: python pipeline_cli.py bundle-jobs   (do not edit by hand)\n"
                  "# Every job, from the jobs and sources sections of\n"
                  "# ridership_pipeline/config/pipeline_config.yml. Regenerate after changing either;\n"
                  "# CI fails (bundle-jobs --check) when this file and the config disagree.\n")
        return header + yaml.safe_dump({"resources": {"jobs": self.build_job_resources()}}, sort_keys=False,
                                       default_flow_style=False, width=120)
