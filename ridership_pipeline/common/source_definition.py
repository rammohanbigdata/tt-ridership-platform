"""One input dataset as declared in the sources section of pipeline_config.yml: plain data.

SourceConfigValidator builds these from the config and checks them. Bronze ingestion reads
any source the same way, and silver builds every reference table from its definition, so
onboarding a client, route, stop or vehicle is a reference file change, and a new dataset
of a known kind is a config entry, and so is a new event format: its cleansing block maps it
onto the stop_event columns with reusable rules. Only a new kind of fix needs code: one rule.

Each source lands in a raw table (bronze: as delivered) and is cleaned into a cleansed
table (silver). Two kinds of source:
  event      files that arrive over time (APC exports, badge taps). Append-only in
             raw; each file is read once.
  reference  snapshot files (clients, routes, stops, vehicles, invoices). A file is
             appended to raw again only when its content changes (SHA-256), so raw
             keeps every version and an unchanged file costs nothing.
"""
from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class SourceDefinition:
    name: str
    type: str                                       # event or reference
    path: str                                       # folder under data_root
    file_pattern: str                               # file names to read in it, for example *.csv
    format: str                                     # json_lines or csv
    raw_schema: str                                 # raw catalog: raw_schema.raw_table_name, from raw_table
    raw_table_name: str
    cleansed_schema: str                            # cleansed catalog: cleansed_schema.cleansed_table_name
    cleansed_table_name: str
    fields: Tuple[str, ...]                         # the data contract
    optional_fields: Tuple[str, ...] = ()
    columns: Tuple[str, ...] = ()                   # what silver keeps: fields, optional fields, snapshot_date
    required: bool = True                           # False: no file yet is normal
    types: Dict[str, str] = field(default_factory=dict)
    unique_keys: Tuple[Tuple[str, ...], ...] = ()
    checks: Dict[str, str] = field(default_factory=dict)            # rule name -> SQL condition
    derived_columns: Dict[str, str] = field(default_factory=dict)   # column -> SQL expression
    history: Optional[str] = None                   # snapshot: type-2 history from file name dates
    history_key_columns: Tuple[str, ...] = ()       # what one history row describes, e.g. client and vehicle
    client_from_file_prefix: Dict[str, str] = field(default_factory=dict)
    contains_personal_data: bool = False            # True: its schemas get no reader grant
    rebuild_curated_on_change: bool = True             # reference only: a change rebuilds the affected gold dates
    quarantine_schema: Optional[str] = None         # event only: where its unusable rows go (cleansed catalog)
    quarantine_table_name: Optional[str] = None
    conforms_to: Optional[str] = None               # event only: stop_event = combined by curated with the others
    cluster_by: Tuple[str, ...] = ()                # liquid clustering of its cleansed table (Unity Catalog)
    cleansing: Dict[str, object] = field(default_factory=dict)   # event only: how silver cleans it (see the guide)

    SNAPSHOT_DATE_COLUMN = "snapshot_date"          # the YYYY-MM-DD in a snapshot file's name
