# Databricks notebook source
# MAGIC %md
# MAGIC # Ridership pipeline task
# MAGIC Every task of the `tt_ridership_*` jobs runs this notebook with a different `step`.
# MAGIC Parameters come from the bundle (databricks.yml): environment.

# COMMAND ----------
import logging
import os
import sys

sys.path.insert(0, os.getcwd())  # the bundle folder that holds ridership_pipeline/

from ridership_pipeline.orchestration.pipeline_step_runner import PipelineStepRunner  # noqa: E402
from ridership_pipeline.common.pipeline_settings import PipelineSettings  # noqa: E402

for parameter_name, default_value in [("step", ""), ("environment", "dev"), ("run_id", "manual"),
                                      ("month", ""), ("as_of", "")]:
    dbutils.widgets.text(parameter_name, default_value)  # noqa: F821
parameters = {name: dbutils.widgets.get(name).strip()  # noqa: F821
              for name in ("step", "environment", "run_id",
                           "month", "as_of")}

# data_root is left out: on Unity Catalog it is the raw landing volume, for example
# /Volumes/raw_prod/landing/files.
settings = PipelineSettings(environment=parameters["environment"], uses_unity_catalog=True,
                            run_id=parameters["run_id"])
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", force=True)
logging.getLogger("py4j").setLevel(logging.WARNING)
if not parameters["step"]:
    raise ValueError("The 'step' task parameter is empty; set base_parameters.step in databricks.yml")
print(f"step={parameters['step']} environment={settings.environment} "
      f"data={settings.data_root}")

# COMMAND ----------
# Any error propagates, so the job task is marked failed and the job's alerts fire.
PipelineStepRunner(spark, settings).run_step(  # noqa: F821
    parameters["step"], month=parameters["month"], as_of_date=parameters["as_of"])
