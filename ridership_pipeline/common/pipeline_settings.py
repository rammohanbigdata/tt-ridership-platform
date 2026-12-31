"""Settings for one pipeline deployment: where files land, where tables go, data quality limits.

Tables live in three catalogs, one per medallion layer, each with one schema per source or
domain: raw (bronze: files as delivered), cleansed (silver: typed, deduplicated, checked)
and curated (gold: what dashboards, Finance and Genie read). The environment is a suffix,
so prod tables are raw_prod.shuttleops.shuttleops, cleansed_prod.ridership.shuttleops_stop_event,
curated_prod.operations.ops_route_stop_hour. The unit tests run on a Spark session without
catalogs, so there (uses_unity_catalog False) the same name is one schema: raw_prod_shuttleops.shuttleops.

Two sources, one class:
  pipeline_config.yml   quality limits, billing default and the sources (every input
                        dataset: where it lands, its contract, how silver builds it), the
                        same in every environment. Read by PipelineConfigLoader once when
                        this module is imported.
  constructor arguments which environment: environment, uses_unity_catalog, data_root, run_id.
                        They come from the job parameters (databricks.yml), because they differ
                        per environment.
A quality limit or a sources mapping passed to the constructor overrides the file
(the tests use this).
Everything is validated on creation, so a wrong value fails at once, not half-way through a run.
"""
import re
from dataclasses import dataclass
from typing import ClassVar, Dict, List, Optional, Tuple

from ridership_pipeline.common.pipeline_config_loader import PipelineConfigLoader
from ridership_pipeline.common.source_config_validator import SourceConfigValidator
from ridership_pipeline.common.source_definition import SourceDefinition


@dataclass
class PipelineSettings:
    data_root: Optional[str] = None                     # folder holding landing/ and reference/;
                                                        # None on Databricks = the raw landing volume
    environment: str = "dev"                            # suffix of every catalog or schema: raw_dev, raw_prod
    uses_unity_catalog: bool = False                    # True on Databricks; False only in the unit tests
    run_id: str = "manual"                              # the Databricks job run id ({{job.run_id}})
    max_quarantine_percent: Optional[float] = None      # None = take the value from pipeline_config.yml
    max_stop_distance_meters: Optional[float] = None
    default_rate_per_boarding: Optional[float] = None
    sources: Optional[Dict[str, SourceDefinition]] = None     # None = the sources in pipeline_config.yml
    auto_loader_options: Optional[Dict[str, str]] = None       # None = auto_loader_options in pipeline_config.yml

    # Filled from pipeline_config.yml (PipelineConfigLoader) when this module is imported.
    CONFIG: ClassVar[dict] = {}
    SOURCES: ClassVar[Dict[str, SourceDefinition]] = {}

    # Structural, not configuration: the table names in docs and governance SQL depend on these.
    LAYERS: ClassVar[Tuple[str, ...]] = ("raw", "cleansed", "curated")
    # Schemas the pipeline itself writes; the sources add their own raw and cleansed schemas.
    PIPELINE_SCHEMAS: ClassVar[Tuple[Tuple[str, str], ...]] = (
        ("raw", "landing"), ("cleansed", "ridership"), ("cleansed", "reference"),
        ("curated", "operations"), ("curated", "finance"), ("curated", "audit"))
    # Names and the run id are written into SQL text, so only safe characters are allowed.
    SQL_IDENTIFIER_PATTERN: ClassVar[str] = r"[A-Za-z_][A-Za-z0-9_]*"
    PRINCIPAL_PATTERN: ClassVar[str] = r"[A-Za-z0-9_.@+\-]+"   # no spaces, backticks or quotes: it goes into GRANT
    RUN_ID_PATTERN: ClassVar[str] = r"[A-Za-z0-9_.:\-]+"

    def __post_init__(self) -> None:
        """Fill the limits and mappings not passed in from the config file, then reject invalid settings.

        Raises:
            ValueError: naming the setting, its value and what is allowed.
        """
        if self.max_quarantine_percent is None:
            self.max_quarantine_percent = float(self.CONFIG["data_quality"]["max_quarantine_percent"])
        if self.max_stop_distance_meters is None:
            self.max_stop_distance_meters = float(self.CONFIG["data_quality"]["max_stop_distance_meters"])
        if self.default_rate_per_boarding is None:
            self.default_rate_per_boarding = float(self.CONFIG["billing"]["default_rate_per_boarding"])
        if self.sources is None:
            self.sources = dict(self.SOURCES)
        if self.auto_loader_options is None:
            self.auto_loader_options = {option: str(value).lower() if isinstance(value, bool) else str(value)
                                        for option, value in self.CONFIG["auto_loader_options"].items()}

        source_config_validator = SourceConfigValidator()
        problems = [f"sources.{source.name}.client_from_file_prefix {problem}"
                    for source in self.sources.values() if source.client_from_file_prefix
                    for problem in source_config_validator.find_file_prefix_problems(source.client_from_file_prefix)]
        if not re.fullmatch(self.SQL_IDENTIFIER_PATTERN, self.environment or ""):
            problems.append(f"environment '{self.environment}' must be letters, digits and underscores")
        if not self.data_root and self.uses_unity_catalog and not problems:
            self.data_root = "/Volumes/" + self.schema_name("raw", "landing").replace(".", "/") + "/files"
        if not self.data_root or not self.data_root.strip():
            problems.append("data_root is empty: give the folder that holds landing/ and reference/")
        if not 0 <= self.max_quarantine_percent <= 100:
            problems.append(f"max_quarantine_percent {self.max_quarantine_percent} must be between 0 and 100")
        if self.max_stop_distance_meters <= 0:
            problems.append(f"max_stop_distance_meters {self.max_stop_distance_meters} must be positive")
        if self.default_rate_per_boarding < 0:
            problems.append(f"default_rate_per_boarding {self.default_rate_per_boarding} cannot be negative")
        if problems:
            raise ValueError("Invalid pipeline settings: " + "; ".join(problems))

    def __setattr__(self, attribute_name: str, value) -> None:
        """Check run_id whenever it is set, also when a runner changes it between runs (it is written into SQL).

        Raises:
            ValueError: if run_id contains characters other than letters, digits and _ . : -
        """
        if attribute_name == "run_id" and not re.fullmatch(self.RUN_ID_PATTERN, str(value or "")):
            raise ValueError(f"run_id '{value}' may contain only letters, digits and _ . : -")
        super().__setattr__(attribute_name, value)

    def schema_name(self, layer: str, schema: str) -> str:
        """Full name of a schema in a layer: raw_prod.shuttleops on Unity Catalog, raw_prod_shuttleops in the unit tests.

        Raises:
            ValueError: if the layer is not one of LAYERS.
        """
        if layer not in self.LAYERS:
            raise ValueError(f"Unknown layer '{layer}'; expected one of {', '.join(self.LAYERS)}")
        if self.uses_unity_catalog:
            return f"{layer}_{self.environment}.{schema}"
        return f"{layer}_{self.environment}_{schema}"

    def table_name(self, layer: str, schema: str, table: str) -> str:
        """Full table name, for example cleansed_prod.ridership.shuttleops_stop_event."""
        return f"{self.schema_name(layer, schema)}.{table}"

    def all_schemas(self) -> List[Tuple[str, str]]:
        """Every (layer, schema) the pipeline uses: its own and each source's raw, cleansed and quarantine schema."""
        source_schemas = [(layer, schema) for source in self.sources.values()
                          for layer, schema in (("raw", source.raw_schema), ("cleansed", source.cleansed_schema),
                                                ("cleansed", source.quarantine_schema)) if schema]
        return list(dict.fromkeys(list(self.PIPELINE_SCHEMAS) + source_schemas))

    def data_path(self, *path_parts: str) -> str:
        """Path under data_root, for example <data_root>/reference/clients."""
        return "/".join([self.data_root.rstrip("/")] + [part.strip("/") for part in path_parts])

    def sources_of_type(self, source_type: str) -> List[SourceDefinition]:
        """The sources of one type (event or reference), in config order."""
        return [source for source in self.sources.values() if source.type == source_type]

    def stop_event_tables(self) -> List[str]:
        """Full names of every cleansed stop-event table (one per APC feed), which curated combines."""
        return [self.table_name("cleansed", source.cleansed_schema, source.cleansed_table_name)
                for source in self.sources.values() if source.conforms_to == "stop_event"]

    def source(self, source_name: str) -> SourceDefinition:
        """One source by name.

        Raises:
            ValueError: if no source of that name is configured.
        """
        if source_name not in self.sources:
            raise ValueError(f"Unknown source '{source_name}'; expected one of {', '.join(self.sources)}")
        return self.sources[source_name]

    def checkpoint_path(self, checkpoint_name: str) -> str:
        """Folder for an Auto Loader checkpoint or schema location."""
        return self.data_path("_checkpoints", checkpoint_name)


PipelineSettings.CONFIG, PipelineSettings.SOURCES = PipelineConfigLoader().read_and_validate()
