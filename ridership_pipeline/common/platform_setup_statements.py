"""The SQL a platform persona runs before the pipeline is deployed: the pipeline creates only tables.

A workspace admin, or a privileged infrastructure principal, creates the catalogs
raw_<env>, cleansed_<env> and curated_<env>, every schema the pipeline and its sources use, and the landing volume,
then grants the pipeline principal only what it needs: USE on catalogs and schemas,
CREATE TABLE, SELECT and MODIFY on its schemas, and READ / WRITE on the landing volume.
Optionally, readers get SELECT on every schema except the landing volume and the schemas of
sources that contain personal data. The statements come from the settings and the sources
in pipeline_config.yml, so a new source's schemas are included automatically. Print them
with: python pipeline_cli.py platform-sql --help
"""
import re
from typing import List, Optional
from ridership_pipeline.common.pipeline_settings import PipelineSettings

class PlatformSetupStatements:
    def __init__(self, settings: PipelineSettings):
        """Bind the statements to one deployment's environment."""
        self.settings = settings

    def build_statements(self, pipeline_principal: Optional[str] = None, readers: Optional[str] = None) -> List[str]:
        """Every CREATE and GRANT statement, in the order to run them (each is safe to re-run).

        Args:
            pipeline_principal: the service principal (application ID) or group the jobs run as;
                gets the pipeline's grants. Grants exist only with Unity Catalog.
            readers: an optional user or group that may read every non-personal schema.

        Raises:
            ValueError: if a principal has characters that cannot go into a GRANT.
        """
        for principal in (pipeline_principal, readers):
            if principal and not re.fullmatch(self.settings.PRINCIPAL_PATTERN, principal):
                raise ValueError(f"'{principal}' must be a user email, group name or application ID")
        uses_unity_catalog = self.settings.uses_unity_catalog
        all_schemas = self.settings.all_schemas()
        landing_schema = self.settings.schema_name("raw", "landing")

        statements = []
        if uses_unity_catalog:
            statements += [f"CREATE CATALOG IF NOT EXISTS {layer}_{self.settings.environment}"
                           for layer in self.settings.LAYERS]
        statements += [f"CREATE SCHEMA IF NOT EXISTS {self.settings.schema_name(layer, schema)}"
                       for layer, schema in all_schemas]
        if not uses_unity_catalog:
            return statements
        statements.append(f"CREATE VOLUME IF NOT EXISTS {landing_schema}.files")

        catalogs = list(dict.fromkeys(self.settings.schema_name(layer, schema).split(".")[0]
                                      for layer, schema in all_schemas))
        if pipeline_principal:
            statements += [f"GRANT USE CATALOG ON CATALOG {catalog} TO `{pipeline_principal}`" for catalog in catalogs]
            statements += [f"GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA "
                           f"{self.settings.schema_name(layer, schema)} TO `{pipeline_principal}`"
                           for layer, schema in all_schemas if schema != "landing"]
            statements += [f"GRANT USE SCHEMA ON SCHEMA {landing_schema} TO `{pipeline_principal}`",
                           f"GRANT READ VOLUME, WRITE VOLUME ON VOLUME {landing_schema}.files TO `{pipeline_principal}`"]
        if readers:
            personal_data_schemas = {(layer, schema) for source in self.settings.sources.values()
                                     if source.contains_personal_data
                                     for layer, schema in (("raw", source.raw_schema),
                                                           ("cleansed", source.cleansed_schema))}
            readable_schemas = [(layer, schema) for layer, schema in all_schemas
                                if schema != "landing" and (layer, schema) not in personal_data_schemas]
            statements += [f"GRANT USE CATALOG ON CATALOG {catalog} TO `{readers}`" for catalog in dict.fromkeys(
                self.settings.schema_name(layer, schema).split(".")[0] for layer, schema in readable_schemas)]
            statements += [f"GRANT USE SCHEMA, SELECT ON SCHEMA {self.settings.schema_name(layer, schema)} "
                           f"TO `{readers}`" for layer, schema in readable_schemas]
        return statements
