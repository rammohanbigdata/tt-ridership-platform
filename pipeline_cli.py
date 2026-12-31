#!/usr/bin/env python3
"""Deployment tools for the Databricks pipeline, used by the GitHub workflows.

  python pipeline_cli.py stage --output /tmp/stage
                                                every sample file in the landing layout, for upload
  python pipeline_cli.py platform-sql --environment dev --pipeline-principal <application-id> \
                                   [--readers you@example.com]
                                                the CREATE and GRANT statements a platform admin runs
  python pipeline_cli.py bundle-jobs [--output resources/generated_jobs.yml] [--check]
                                                write every Databricks job from the jobs section of the config
  python pipeline_cli.py bundle-jobs --list-watched-tables | --without-table-update-trigger
                                                used by the GitHub workflow on an environment's first deploy

The pipeline itself runs only on Databricks (databricks_job_entrypoint.py).
"""
import argparse
import fnmatch
import glob
import os
import shutil
import sys
import tempfile
import zipfile

from ridership_pipeline.common.pipeline_error import PipelineError

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))


class PipelineCommandLine:
    def __init__(self, arguments: argparse.Namespace):
        """Keep the parsed command-line arguments."""
        self.arguments = arguments

    def print_platform_sql(self) -> None:
        """Print the statements a platform admin runs before the first deploy (the pipeline creates only tables).

        Raises:
            ValueError: if the environment or a principal is invalid.
        """
        from ridership_pipeline.common.pipeline_settings import PipelineSettings
        from ridership_pipeline.common.platform_setup_statements import PlatformSetupStatements

        settings = PipelineSettings(environment=self.arguments.environment, uses_unity_catalog=True)
        statements = PlatformSetupStatements(settings).build_statements(self.arguments.pipeline_principal,
                                                                        self.arguments.readers)
        print(";\n".join(statements) + ";")

    def write_bundle_jobs(self) -> None:
        """Write every Databricks job (resources/generated_jobs.yml) from the jobs and sources sections of the config.

        With --check, write nothing and fail if the file differs from what the config generates.
        With --list-watched-tables, print the tables the transformation job's trigger watches.
        With --without-table-update-trigger, leave that trigger out (an environment's first deploy).

        Raises:
            SystemExit: with --check, if the file is missing or out of date.
        """
        from ridership_pipeline.common.pipeline_settings import PipelineSettings
        from ridership_pipeline.orchestration.databricks_job_generator import DatabricksJobGenerator

        generator = DatabricksJobGenerator(PipelineSettings(data_root="."),
                                           include_table_update_trigger=not self.arguments.without_table_update_trigger)
        if self.arguments.list_watched_tables:
            for job in generator.build_job_resources().values():
                for table_name in job.get("trigger", {}).get("table_update", {}).get("table_names", []):
                    print(table_name)
            return
        generated_text = generator.build_resource_file_text()
        if self.arguments.check:
            committed_text = open(self.arguments.output).read() if os.path.isfile(self.arguments.output) else ""
            if committed_text != generated_text:
                raise SystemExit(f"{self.arguments.output} does not match pipeline_config.yml: run "
                                 f"python pipeline_cli.py bundle-jobs and commit the result")
            print(f"{self.arguments.output} matches the config")
            return
        with open(self.arguments.output, "w") as resource_file:
            resource_file.write(generated_text)
        print(f"wrote {self.arguments.output}")

    def stage_sample_files(self) -> None:
        """Unzip the sample and copy every file into --output in the landing layout.

        Event files keep their folders (landing/<source>/<arrival date>/). Each reference file goes
        to the folder of the reference source whose file_pattern it matches (reference/clients/clients.csv),
        as the supplier delivers them, so its file arrival trigger starts only that source's job.

        Raises:
            PipelineError: if the zip is missing or damaged, or holds no landing/ folder.
        """
        from ridership_pipeline.common.pipeline_settings import PipelineSettings   # needs PyYAML

        extract_folder = tempfile.mkdtemp(prefix="tt_sample_")
        try:
            with zipfile.ZipFile(self.arguments.zip) as sample_zip:
                sample_zip.extractall(extract_folder)
        except (FileNotFoundError, zipfile.BadZipFile) as error:
            raise PipelineError(f"Cannot read the sample zip {self.arguments.zip}: {error}",
                                suggested_action="put tt_take_home_data.zip in sample_data/ or pass --zip") from error
        landing_folders = glob.glob(os.path.join(extract_folder, "**", "landing"), recursive=True)
        if not landing_folders:
            raise PipelineError(f"No landing/ folder in {self.arguments.zip}",
                                suggested_action="check this is the take-home sample zip")
        source_root = os.path.dirname(landing_folders[0])
        reference_folder_by_pattern = {source.file_pattern: source.path
                                       for source in PipelineSettings.SOURCES.values() if source.type == "reference"}
        for folder, _, file_names in os.walk(source_root):
            for file_name in file_names:
                source_file = os.path.join(folder, file_name)
                destination_file = os.path.join(self.arguments.output, os.path.relpath(source_file, source_root))
                if folder == os.path.join(source_root, "reference"):
                    reference_folder = next((path for pattern, path in reference_folder_by_pattern.items()
                                             if fnmatch.fnmatch(file_name, pattern)), None)
                    if reference_folder:
                        destination_file = os.path.join(self.arguments.output, reference_folder, file_name)
                os.makedirs(os.path.dirname(destination_file), exist_ok=True)
                shutil.copy2(source_file, destination_file)
        shutil.rmtree(extract_folder, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zip", default=os.path.join(PROJECT_ROOT, "sample_data", "tt_take_home_data.zip"))
    commands = parser.add_subparsers(dest="command", required=True)
    stage_command = commands.add_parser("stage", help="copy every sample file into a folder, for upload")
    stage_command.add_argument("--output", required=True)
    platform_command = commands.add_parser("platform-sql", help="print the CREATE and GRANT statements a "
                                                                "platform admin runs before the first deploy")
    platform_command.add_argument("--environment", default="dev")
    platform_command.add_argument("--pipeline-principal", help="application ID or group the jobs run as")
    platform_command.add_argument("--readers", help="optional user or group that may read non-personal schemas")
    jobs_command = commands.add_parser("bundle-jobs", help="write the Databricks jobs for every feed from the config")
    jobs_command.add_argument("--output", default=os.path.join(PROJECT_ROOT, "resources", "generated_jobs.yml"))
    jobs_command.add_argument("--check", action="store_true",
                              help="fail if the file does not match the config (CI); write nothing")
    jobs_command.add_argument("--list-watched-tables", action="store_true",
                              help="print the tables the transformation job's table update trigger watches")
    jobs_command.add_argument("--without-table-update-trigger", action="store_true",
                              help="leave the table update trigger out: Databricks refuses it until the tables exist")
    parsed_arguments = parser.parse_args()

    command_line = PipelineCommandLine(parsed_arguments)
    try:
        if parsed_arguments.command == "platform-sql":
            command_line.print_platform_sql()
        elif parsed_arguments.command == "bundle-jobs":
            command_line.write_bundle_jobs()
        else:
            command_line.stage_sample_files()
    except (PipelineError, ValueError) as error:
        print(f"FAILED: {error}", file=sys.stderr)
        sys.exit(1)
