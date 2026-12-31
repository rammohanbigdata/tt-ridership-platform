"""Answers the take-home questions (a), (b) and (c) with SQL on the gold and finance tables.

The report is written as one markdown file, summary.md: every answer table, the exact SQL
that produced it (folded under the table), plus the data quality checks the last run flagged
(only the rows that arrived that day; whole-sample counts are in docs/data_quality_findings.md). On Databricks it lands in the landing volume and
the GitHub workflow shows it on the run's summary page.
"""
import logging
import os
import textwrap
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings

logger = logging.getLogger(__name__)


class ResultsReport:
    # (title, SQL). {stop_events} is every feed's cleansed stop-event table combined; {operations} and {finance} are schema names.
    QUESTIONS = (
        ("(a) October billable boardings vs closed invoice", """
            -- invoiced_boardings : what Finance billed on Nov 3 (frozen, finance.billing_monthly_closed)
            -- known_at_close     : our count using only data that had arrived by the close date
            -- current_boardings  : our count today, including data that arrived after the close
            WITH stop_events AS (
              SELECT client_code, boardings, first_arrival_date, date_format(service_date, 'yyyy-MM') AS service_month
              FROM {stop_events}
            )
            SELECT closed.client_code,
                   closed.service_month,
                   closed.billed_boardings                                                              AS invoiced_boardings,
                   SUM(CASE WHEN events.first_arrival_date <= closed.closed_on THEN events.boardings END) AS known_at_close,
                   SUM(events.boardings)                                                                 AS current_boardings,
                   SUM(events.boardings) - closed.billed_boardings                                       AS late_boardings,
                   CAST((SUM(events.boardings) - closed.billed_boardings) * closed.rate_per_boarding AS DECIMAL(12,2))
                                                                                                         AS late_amount_usd
            FROM {finance}.billing_monthly_closed closed
            JOIN stop_events events
              ON events.client_code = closed.client_code AND events.service_month = closed.service_month
            WHERE closed.service_month = '2026-10'
            GROUP BY closed.client_code, closed.service_month, closed.billed_boardings, closed.closed_on,
                     closed.rate_per_boarding
            ORDER BY closed.client_code"""),

        ("(b) Top 3 route-hours by peak occupancy %, last complete week", """
            -- Route-hour = one route, one service date, one local hour. Ties share a rank.
            -- Occupancy % = passengers on board / (seated + standing) capacity on that date.
            WITH last_complete_week AS (
              SELECT CASE WHEN dayofweek(MAX(service_date)) = 1                 -- data ends on a Sunday
                          THEN to_date(date_trunc('week', MAX(service_date)))
                          ELSE date_sub(to_date(date_trunc('week', MAX(service_date))), 7) END AS week_start
              FROM {operations}.ops_route_stop_hour
            ), route_hours AS (
              SELECT ops.client_code, ops.route_id, ops.route_name, ops.service_date, ops.local_hour,
                     MAX(ops.peak_occupancy_pct) AS peak_occupancy_pct,
                     MAX(ops.peak_load)          AS peak_load,
                     SUM(ops.boardings)          AS boardings
              FROM {operations}.ops_route_stop_hour ops CROSS JOIN last_complete_week week
              WHERE ops.service_date BETWEEN week.week_start AND date_add(week.week_start, 6)
                AND ops.hour_known AND ops.peak_occupancy_pct IS NOT NULL
              GROUP BY ops.client_code, ops.route_id, ops.route_name, ops.service_date, ops.local_hour
            )
            SELECT * FROM (SELECT RANK() OVER (ORDER BY peak_occupancy_pct DESC) AS rank, * FROM route_hours)
            WHERE rank <= 3
            ORDER BY rank, service_date, local_hour"""),

        ("(b, alternative reading) Top 3 route x hour-of-day, same week, across all days", """
            WITH last_complete_week AS (
              SELECT CASE WHEN dayofweek(MAX(service_date)) = 1
                          THEN to_date(date_trunc('week', MAX(service_date)))
                          ELSE date_sub(to_date(date_trunc('week', MAX(service_date))), 7) END AS week_start
              FROM {operations}.ops_route_stop_hour
            ), route_hours_of_day AS (
              SELECT ops.client_code, ops.route_id, ops.route_name, ops.local_hour,
                     MAX(ops.peak_occupancy_pct)          AS peak_occupancy_pct,
                     ROUND(AVG(ops.avg_occupancy_pct), 1) AS avg_occupancy_pct,
                     SUM(ops.over_capacity_visits)        AS over_capacity_visits
              FROM {operations}.ops_route_stop_hour ops CROSS JOIN last_complete_week week
              WHERE ops.service_date BETWEEN week.week_start AND date_add(week.week_start, 6)
                AND ops.hour_known AND ops.peak_occupancy_pct IS NOT NULL
              GROUP BY ops.client_code, ops.route_id, ops.route_name, ops.local_hour
            )
            SELECT * FROM (SELECT RANK() OVER (ORDER BY peak_occupancy_pct DESC) AS rank, * FROM route_hours_of_day)
            WHERE rank <= 3
            ORDER BY rank, local_hour"""),

        ("(c) HHS week-over-week boardings", """
            -- Weeks start Monday, on the client's local service date.
            SELECT week_start,
                   COUNT(DISTINCT service_date)                                    AS service_days,
                   SUM(boardings)                                                  AS boardings,
                   SUM(boardings) - LAG(SUM(boardings)) OVER (ORDER BY week_start) AS change,
                   ROUND(100.0 * (SUM(boardings) - LAG(SUM(boardings)) OVER (ORDER BY week_start))
                         / LAG(SUM(boardings)) OVER (ORDER BY week_start), 2)      AS change_pct,
                   SUM(incomplete_trips)                                           AS incomplete_trips
            FROM {operations}.route_day_capacity
            WHERE client_code = 'HHS'
            GROUP BY week_start
            ORDER BY week_start"""),
    )

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the report to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def write_results_summary(self) -> str:
        """Run every question, add this run's flagged data quality checks, and write <data_root>/results/summary.md.

        Returns:
            The markdown text that was written.

        Raises:
            PipelineError: naming the question whose SQL failed, or if summary.md cannot be written.
        """
        self.table_store.require_tables({
            self.settings.table_name("curated", "operations", "ops_route_stop_hour"): "curated",
            self.settings.table_name("curated", "operations", "route_day_capacity"): "curated",
            self.settings.table_name("curated", "audit", "dq_results"): "any pipeline step"}, step_name="results")
        output_folder = self.settings.data_path("results")
        combined_stop_events = "\n                UNION ALL ".join(
            f"SELECT client_code, boardings, first_arrival_date, service_date FROM {table_name}"
            for table_name in self.settings.stop_event_tables() if self.table_store.table_exists(table_name))
        schema_names = {"stop_events": f"({combined_stop_events}) AS combined_stop_events",
                        "operations": self.settings.schema_name("curated", "operations"),
                        "finance": self.settings.schema_name("curated", "finance")}
        markdown_lines = ["# Results", ""]

        for title, question_sql in self.QUESTIONS:
            executed_sql = question_sql.format(**schema_names)
            try:
                answer = self.spark.sql(executed_sql)
                answer_rows = [["" if value is None else str(value) for value in row] for row in answer.collect()]
            except AnalysisException as error:
                if error.getErrorClass() != "TABLE_OR_VIEW_NOT_FOUND":
                    raise PipelineError(f"Results query '{title}' failed: {error}", step_name="results",
                                        suggested_action="check the gold and finance tables were built by this run"
                                        ) from error
                # A table this question needs is not built yet (Finance's closed invoice arrives on the 3rd).
                missing_table = str(error).split("`.`")[-1].split("`")[0] if "`.`" in str(error) else "a table"
                logger.info("Results question '%s' not answered yet: %s does not exist", title, missing_table)
                markdown_lines += [f"## {title}", "", f"Not available yet: {missing_table} has not been built.", ""]
                continue
            except Exception as error:
                raise PipelineError(f"Results query '{title}' failed: {error}", step_name="results",
                                    suggested_action="check the gold and finance tables were built by this run") from error
            markdown_lines += [f"## {title}", "",
                               "| " + " | ".join(answer.columns) + " |",
                               "|" + "---|" * len(answer.columns)]
            markdown_lines += ["| " + " | ".join(row) + " |" for row in answer_rows]
            markdown_lines += ["", "<details><summary>SQL</summary>", "", "```sql",
                               textwrap.dedent(executed_sql).strip(), "```", "", "</details>", ""]

        flagged_checks = self.spark.sql(f"""
            SELECT check_name, source, severity, status, row_count, details
            FROM {self.settings.table_name('curated', 'audit', 'dq_results')}
            WHERE run_id = '{self.settings.run_id}' AND status != 'passed' AND severity != 'info'
            ORDER BY CASE severity WHEN 'fail' THEN 0 WHEN 'quarantine' THEN 1 ELSE 2 END, check_name""").collect()
        markdown_lines += [f"## Data quality: flagged on the last arrival day ({self.settings.run_id})", "",
                           "Only the checks of this last run, which read only the rows that arrived that day. "
                           "Counts for the whole sample are in [docs/data_quality_findings.md]"
                           "(../docs/data_quality_findings.md); every check of every run is in "
                           "[dq_results.csv](dq_results.csv).", "",
                           "| check | source | severity | status | rows | details |",
                           "|---|---|---|---|---|---|"]
        markdown_lines += [f"| {check.check_name} | {check.source} | {check.severity} | {check.status} "
                           f"| {check.row_count} | {check.details} |" for check in flagged_checks]

        summary_text = "\n".join(markdown_lines) + "\n"
        summary_path = os.path.join(output_folder, "summary.md")
        try:
            os.makedirs(output_folder, exist_ok=True)
            with open(summary_path, "w") as summary_file:
                summary_file.write(summary_text)
        except OSError as error:
            raise PipelineError(f"Could not write {summary_path}: {error}", step_name="results",
                                suggested_action="check the folder (or landing volume) is writable") from error
        logger.info("Results written to %s", summary_path)
        return summary_text
