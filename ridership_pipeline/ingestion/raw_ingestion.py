"""Raw layer: keep exactly what arrived, plus its arrival date and load time.

One generic ingestion for every source declared in pipeline_config.yml (sources section).
Every value is stored as text, so a type change at the source (ShuttleOps began sending
counts as strings in November 2026) can never fail ingestion. Raw judges nothing and
records no quality checks: a renamed or missing column, a bad value or a duplicate is
found by the cleansed step (the contract check, then the feed's cleansing). What raw did,
rows and files written, is in the job's task log.

Event sources: Databricks Auto Loader with trigger(availableNow), so each file is read exactly
once, tracked by its checkpoint, and the job stops when it has caught up. The file path is not stored on the rows. What the pipeline needs from it is taken when the file
is read: the arrival date (from the <YYYY-MM-DD> folder) and, for a source whose rows carry no
client (client_from_file_prefix), the client as _client_code.
Reference sources (snapshot files, often replaced under the same name):
  a file is appended only when its SHA-256 differs from its latest version, so every
  version is kept, an unchanged file is not read again, and a file reverted to older
  content is a new version too. Each row carries only _file_hash and _ingested_at; the file's
  name, and the date in it, are in the reference_file_versions log under that hash. Files with
  the same content in one load are stored once. The latest hash of every
  file is looked up in the small curated audit table reference_file_versions, never by
  scanning the raw tables, so the check costs the same however much history there is.

Built for large volumes: no step counts or scans a whole raw table. Auto Loader options
(for example file notifications, or a limit on files per micro-batch) come from
auto_loader_options in pipeline_config.yml.
"""
import datetime as dt
import glob
import hashlib
import logging
import os
import shutil
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from ridership_pipeline.common.delta_table_store import DeltaTableStore
from ridership_pipeline.common.pipeline_error import PipelineError
from ridership_pipeline.common.pipeline_settings import PipelineSettings
from ridership_pipeline.common.source_definition import SourceDefinition

logger = logging.getLogger(__name__)


class RawIngestion:
    # Source format -> Spark reader. JSON lines are kept as raw text and parsed in the cleansed step.
    SPARK_READER_BY_FORMAT = {"json_lines": "text", "csv": "csv"}

    def __init__(self, spark: SparkSession, settings: PipelineSettings):
        """Bind the ingestion to one Spark session and one deployment."""
        self.spark = spark
        self.settings = settings
        self.table_store = DeltaTableStore(spark, settings)

    def ingest_event_source(self, source_name: str) -> int:
        """Load every file of an event source that is not in bronze yet; return the number of new rows.

        Args:
            source_name: an event source in the config, for example shuttleops.

        Raises:
            ValueError: if source_name is not a configured event source.
            PipelineError: if the files cannot be read or written.
        """
        source = self.settings.source(source_name)
        if source.type != "event":
            raise ValueError(f"Source '{source_name}' is a {source.type} source; "
                             f"reference sources are loaded by ingest_changed_reference_files")
        raw_table = self.settings.table_name("raw", source.raw_schema, source.raw_table_name)
        landing_path = self.settings.data_path(source.path)

        new_row_count = self.stream_new_event_files_with_auto_loader(source, landing_path, raw_table)
        logger.info("Raw %s: %s new rows into %s", source_name, new_row_count, raw_table)
        return new_row_count

    def stream_new_event_files_with_auto_loader(self, source: SourceDefinition, landing_path: str,
                                                raw_table: str) -> int:
        """Run Auto Loader once over everything not yet seen (availableNow) and return the rows added.

        A raw table that does not exist (first run, dropped, or renamed in the config) starts from
        scratch: an old checkpoint would otherwise say every file was already loaded.

        Raises:
            PipelineError: if the stream fails; its checkpoint means the next run resumes where it stopped.
        """
        if not self.table_store.table_exists(raw_table):
            for checkpoint_name in (f"bronze_{source.name}", f"schema_{source.name}"):
                shutil.rmtree(self.settings.checkpoint_path(checkpoint_name), ignore_errors=True)
        spark_reader = self.SPARK_READER_BY_FORMAT[source.format]
        stream_reader = (self.spark.readStream.format("cloudFiles")
                         .options(**self.settings.auto_loader_options)
                         .option("cloudFiles.format", spark_reader)
                         .option("pathGlobFilter", source.file_pattern)
                         .option("cloudFiles.schemaLocation",
                                 self.settings.checkpoint_path(f"schema_{source.name}")))
        if spark_reader == "csv":
            stream_reader = (stream_reader.option("header", True)
                             .option("cloudFiles.inferColumnTypes", False)
                             .option("cloudFiles.schemaEvolutionMode", "rescue"))
        try:
            streaming_query = (self.add_file_metadata_columns(stream_reader.load(landing_path), source).writeStream
                               .option("checkpointLocation", self.settings.checkpoint_path(f"bronze_{source.name}"))
                               .option("mergeSchema", True)
                               .trigger(availableNow=True)
                               .toTable(raw_table))
            streaming_query.awaitTermination()
        except Exception as error:
            raise PipelineError(
                f"Auto Loader failed for {source.name} reading {landing_path} into {raw_table}: {error}",
                suggested_action="check the landing volume exists and the files are readable; "
                                 "re-running resumes from the checkpoint without duplicates") from error
        # Rows read, from the stream's own progress: counting the table would scan all of it.
        # (Progress keeps the last 100 micro-batches; the count is for the log only. On serverless a
        # progress entry can hold numInputRows as None, so None counts as 0.)
        return sum(progress.get("numInputRows") or 0 for progress in streaming_query.recentProgress)

    def ingest_changed_reference_files(self, source_name: str) -> int:
        """Append every file of one reference source that is new or whose content changed; return the files appended.

        Its new versions are appended in one write (all or none), with one entry per file in the
        version log. Header names are trimmed (Delta does not allow spaces in column names);
        values are kept as delivered. A required source with no file yet is only logged: its
        cleansed step stops the run, and names the file to deliver. Each reference source has
        its own job, so only this source's files are hashed.

        Raises:
            ValueError: if source_name is not a configured reference source.
            PipelineError: if a file cannot be read or the append fails.
        """
        source = self.settings.source(source_name)
        if source.type != "reference":
            raise ValueError(f"Source '{source_name}' is a {source.type} source; use ingest_event_source")
        versions_table = self.settings.table_name("curated", "audit", "reference_file_versions")
        newest_version_first = Window.partitionBy("source_file").orderBy(F.col("ingested_at").desc())
        latest_hash_by_file = {row["source_file"]: row["file_hash"] for row in self.spark.table(versions_table)
                               .where(F.col("source_name") == source.name)
                               .withColumn("version_rank", F.row_number().over(newest_version_first))
                               .where("version_rank = 1").collect()}
        raw_table = self.settings.table_name("raw", source.raw_schema, source.raw_table_name)
        if not self.table_store.table_exists(raw_table):
            latest_hash_by_file = {}   # dropped or renamed raw table: load every file again, whatever the log says
        landed_files = sorted(os.path.abspath(path) for path in
                              glob.glob(os.path.join(self.settings.data_path(source.path), source.file_pattern)))
        if not landed_files:
            logger.log(logging.WARNING if source.required else logging.INFO,
                       "Reference %s: no file matches %s/%s yet", source.name, source.path, source.file_pattern)
        hash_by_file = {}
        for path in landed_files:
            file_digest = hashlib.sha256()
            with open(path, "rb") as reference_file:
                for chunk in iter(lambda: reference_file.read(8 * 1024 * 1024), b""):   # any file size
                    file_digest.update(chunk)
            hash_by_file[path] = file_digest.hexdigest()
        changed_files = [path for path in landed_files if latest_hash_by_file.get(path) != hash_by_file[path]]

        if changed_files:
            try:
                new_versions, stored_hashes = None, set()
                for path in changed_files:
                    if hash_by_file[path] in stored_hashes:   # same content as a file already in this load
                        continue
                    stored_hashes.add(hash_by_file[path])
                    raw_rows = self.spark.read.option("header", True).option("inferSchema", False).csv(path)
                    header = [column.strip() for column in raw_rows.columns]
                    file_rows = (raw_rows.select(*[F.col(f"`{column}`").alias(name)
                                                   for column, name in zip(raw_rows.columns, header)])
                                 .withColumn("_file_hash", F.lit(hash_by_file[path])))
                    new_versions = file_rows if new_versions is None else new_versions.unionByName(
                        file_rows, allowMissingColumns=True)
                # One load time for the rows and their version log entries, so silver can match them.
                ingested_at = dt.datetime.now(dt.timezone.utc)
                (new_versions.withColumn("_ingested_at", F.lit(ingested_at))
                 .write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(raw_table))
                self.spark.createDataFrame(
                    [(source.name, path, hash_by_file[path], ingested_at) for path in changed_files],
                    "source_name string, source_file string, file_hash string, ingested_at timestamp") \
                    .write.format("delta").mode("append").saveAsTable(versions_table)
            except Exception as error:
                raise PipelineError(
                    f"Could not append {len(changed_files)} {source.name} files to {raw_table}: {error}",
                    step_name=f"raw_{source.name}",
                    suggested_action="check the files are complete CSV with a header; nothing was appended"
                ) from error
        logger.info("Raw %s: %s of %s files appended as a new version; unchanged files were not read",
                    source.name, len(changed_files), len(landed_files))
        return len(changed_files)

    def add_file_metadata_columns(self, source_rows: DataFrame, source: SourceDefinition,
                                  file_path=None) -> DataFrame:
        """Add the arrival date (from <path>/<YYYY-MM-DD>/file), the load time and, for a source whose
        rows carry no client, the client from the file name (_client_code). The path itself is not kept.

        Args:
            file_path: a column with each row's file path; by default the reader's _metadata.file_path.
        """
        file_path = F.col("_metadata.file_path") if file_path is None else file_path
        rows = source_rows.withColumn("_arrival_date", F.to_date(F.regexp_extract(
            file_path, r"/(\d{4}-\d{2}-\d{2})/[^/]+$", 1)))
        if source.client_from_file_prefix:
            # Prefixes never overlap (checked when the config loads), so at most one matches.
            file_name = F.regexp_extract(file_path, r"[^/]+$", 0)
            client_from_file_name = F.lit(None).cast("string")
            for file_prefix, client_code in source.client_from_file_prefix.items():
                client_from_file_name = (F.when(file_name.startswith(file_prefix), F.lit(client_code))
                                         .otherwise(client_from_file_name))
            rows = rows.withColumn("_client_code", client_from_file_name)
        return rows.withColumn("_ingested_at", F.current_timestamp())
