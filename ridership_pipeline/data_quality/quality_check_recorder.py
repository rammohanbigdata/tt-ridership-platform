"""Collects the data quality check results of one pipeline step and saves them to audit.dq_results.

Layer of a check (the catalog it judges): cleansed for every source finding, recorded once in
the feed's cleansed step; curated for the checks on our own outputs (the integrity gate before
gold, reconciliations, freshness). Raw records none: it keeps files as they arrived.

Severity of a check:
  info        signal only, no action
  warn        row kept and flagged
  quarantine  row set aside in the feed's quarantine table
  fail        stop the run and alert; gold keeps the last good numbers
A check with zero affected rows is "passed". A fail-severity check with affected rows
is "failed", any other check with affected rows is "flagged".
"""
import datetime as dt
import logging
from typing import List
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings

logger = logging.getLogger(__name__)

class QualityCheckRecorder:
    SEVERITIES = ("info", "warn", "quarantine", "fail")
    LAYERS = ("cleansed", "curated")
    RESULT_SCHEMA = T.StructType([
        T.StructField("run_id", T.StringType()),
        T.StructField("checked_at", T.TimestampType()),
        T.StructField("layer", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("severity", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("row_count", T.LongType()),
        T.StructField("details", T.StringType()),
    ])

    def __init__(self, spark: SparkSession, settings: PipelineSettings, layer: str, source: str):
        """Start an empty log for one layer and source, for example ("cleansed", "ridelink").

        Raises:
            ValueError: if layer is not cleansed or curated.
        """
        if layer not in self.LAYERS:
            raise ValueError(f"Data quality layer must be one of {', '.join(self.LAYERS)}, got '{layer}'")
        self.spark = spark
        self.settings = settings
        self.layer = layer
        self.source = source
        self.check_results: List[tuple] = []

    def record_check(self, check_name: str, severity: str, affected_rows: int, details: str = "") -> None:
        """Record one check result in memory; save_and_stop_on_failure writes them all.

        Args:
            check_name: short snake_case name, the same in every run (dashboards group by it).
            severity: info, warn, quarantine or fail.
            affected_rows: rows (or items) the check found; 0 means the check passed.
            details: human-readable context shown in the results summary.

        Raises:
            ValueError: if severity is not one of SEVERITIES, or affected_rows is negative.
        """
        if severity not in self.SEVERITIES:
            raise ValueError(f"Check '{check_name}': severity '{severity}' must be one of {', '.join(self.SEVERITIES)}")
        affected_rows = int(affected_rows or 0)
        if affected_rows < 0:
            raise ValueError(f"Check '{check_name}': affected_rows cannot be negative ({affected_rows})")
        if affected_rows == 0:
            status = "passed"
        elif severity == "fail":
            status = "failed"
        else:
            status = "flagged"
        if status == "failed":
            log_level = logging.ERROR
        elif status == "flagged" and severity != "info":
            log_level = logging.WARNING
        else:
            log_level = logging.INFO
        logger.log(log_level, "%s/%s check %s %s: %s rows. %s", self.layer, self.source, check_name, status,
                   affected_rows, details)
        self.check_results.append((self.settings.run_id, dt.datetime.utcnow(), self.layer, self.source,
                                   check_name, severity, status, affected_rows, details))

    def save_and_stop_on_failure(self) -> None:
        """Append the recorded results to audit.dq_results, then raise if any check failed.

        Results are saved before raising, so a failed run still leaves its evidence in the
        audit table for triage.

        Raises:
            PipelineError: listing every failed check; or if the results cannot be saved.
        """
        check_results, self.check_results = self.check_results, []
        if check_results:
            try:
                (self.spark.createDataFrame(check_results, self.RESULT_SCHEMA)
                 .write.format("delta").mode("append")
                 .saveAsTable(self.settings.table_name("curated", "audit", "dq_results")))
            except Exception as error:
                raise PipelineError(f"Could not save {len(check_results)} data quality results for "
                                    f"{self.layer}/{self.source}: {error}",
                                    suggested_action="check the audit schema exists and the pipeline can create tables in it") from error
        failed_checks = [f"{result[4]} ({result[7]} rows): {result[8]}"
                         for result in check_results if result[6] == "failed"]
        if failed_checks:
            raise PipelineError(f"Critical data quality checks failed in {self.layer}/{self.source}: "
                                + "; ".join(failed_checks),
                                suggested_action="see the failed checks in curated.audit.dq_results, and Part C of docs/how_to_guide.md")
