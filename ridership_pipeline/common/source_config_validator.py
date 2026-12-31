"""Checks the sources section of pipeline_config.yml and turns it into SourceDefinition objects.

Every problem is collected and returned, not raised one at a time, so PipelineSettings can
report all of them in one error when the config loads.

Every source spells out where its files are (path, file_pattern, format) and its medallion
path: raw_table and cleansed_table, each <schema>.<table> inside the raw and cleansed
catalogs. Nothing is filled in by convention.
"""
import re
from typing import Dict, List, Optional, Tuple

from ridership_pipeline.common.source_definition import SourceDefinition


class SourceConfigValidator:
    SOURCE_TYPES = ("event", "reference")
    FORMATS = ("json_lines", "csv")
    HISTORY_MODES = ("snapshot",)
    REQUIRED_SETTINGS = ("type", "path", "file_pattern", "format", "raw_table", "cleansed_table", "fields")
    OPTIONAL_SETTINGS = ("contains_personal_data",)
    REFERENCE_ONLY_SETTINGS = ("optional_fields", "required", "types", "unique_keys", "checks",
                               "derived_columns", "history", "rebuild_curated_on_change")
    EVENT_ONLY_SETTINGS = ("client_from_file_prefix", "quarantine_table", "conforms_to", "cluster_by", "cleansing")
    STOP_EVENT_CLEANSING_SETTINGS = ("columns", "timestamp", "stop_id", "event_key", "announced_new_fields")
    EVENT_TABLE_CLEANSING_SETTINGS = ("types", "timestamp", "deduplicate", "keep_columns", "consistency_checks")
    TIMESTAMP_ZONES = ("utc", "client_local")
    # stop_event columns a feed may map from its raw fields (the rest are derived by the cleanser).
    STOP_EVENT_MAPPABLE_COLUMNS = ("source_event_id", "client_code", "vehicle_id", "route_id", "route_name",
                                   "trip_id", "run_number", "stop_id", "stop_name", "boardings", "alightings",
                                   "door_id")
    CONFORMED_RECORD_TYPES = ("stop_event",)      # stop_event sources need a quarantine_table
    COLUMN_TYPE_PATTERN = r"(string|int|long|double|boolean|date|timestamp|decimal\(\d+,\s*\d+\))"
    NAME_PATTERN = r"[A-Za-z_][A-Za-z0-9_]*"

    def build_source_definitions(self, sources_config) -> Tuple[Dict[str, SourceDefinition], List[str]]:
        """Build every source in the config's sources section; return (sources, problems)."""
        if not isinstance(sources_config, dict) or not sources_config:
            return {}, ["'sources' must be a non-empty mapping of source name to its definition"]
        sources, problems = {}, []
        for source_name, source_settings in sources_config.items():
            source, source_problems = self.build_one_source_definition(str(source_name), source_settings)
            problems += [f"'sources.{source_name}' {problem}" for problem in source_problems]
            if source is not None:
                sources[source.name] = source
        raw_tables = [f"{source.raw_schema}.{source.raw_table_name}" for source in sources.values()]
        problems += [f"raw_table {table} is used by more than one source"
                     for table in sorted(set(raw_tables)) if raw_tables.count(table) > 1]
        # Each source's file trigger watches its folder: a shared folder would start every job sharing it.
        source_folders = [source.path.strip("/") for source in sources.values()]
        problems += [f"path {folder} is used by more than one source: give each source its own folder"
                     for folder in sorted(set(source_folders)) if source_folders.count(folder) > 1]
        return sources, problems

    def build_one_source_definition(self, source_name: str, source_settings) -> Tuple[Optional[SourceDefinition],
                                                                                     List[str]]:
        """Check one source's settings; return (its definition, or None if invalid, and its problems)."""
        if not re.fullmatch(self.NAME_PATTERN, source_name):
            return None, ["name must be letters, digits and underscores"]
        if not isinstance(source_settings, dict):
            return None, ["must be a mapping of settings"]
        known_settings = (self.REQUIRED_SETTINGS + self.OPTIONAL_SETTINGS + self.REFERENCE_ONLY_SETTINGS
                          + self.EVENT_ONLY_SETTINGS)
        problems = [f"'{setting}' is missing" for setting in self.REQUIRED_SETTINGS if setting not in source_settings]
        problems += [f"'{setting}' is not a known setting" for setting in source_settings
                     if setting not in known_settings]
        if problems:
            return None, problems
        source_type = source_settings["type"]
        if source_type not in self.SOURCE_TYPES:
            return None, [f"type '{source_type}' must be one of {', '.join(self.SOURCE_TYPES)}"]

        other_type = "event" if source_type == "reference" else "reference"
        other_type_settings = self.EVENT_ONLY_SETTINGS if source_type == "reference" else self.REFERENCE_ONLY_SETTINGS
        problems += [f"'{setting}' is only for {other_type} sources" for setting in source_settings
                     if setting in other_type_settings]
        if source_settings["format"] not in self.FORMATS:
            problems.append(f"format '{source_settings['format']}' must be one of {', '.join(self.FORMATS)}")
        elif source_type == "reference" and source_settings["format"] != "csv":
            problems.append("reference sources must be csv")
        for setting in ("path", "file_pattern"):
            if not isinstance(source_settings[setting], str) or not source_settings[setting].strip():
                problems.append(f"'{setting}' must be a non-empty text")
        schema_and_table = {}
        for setting in ("raw_table", "cleansed_table", "quarantine_table"):
            if setting not in source_settings:
                schema_and_table[setting] = [None, None]
                continue
            table = source_settings[setting]
            parts = table.split(".") if isinstance(table, str) else []
            if len(parts) != 2 or not all(re.fullmatch(self.NAME_PATTERN, part) for part in parts):
                problems.append(f"'{setting}' {table!r} must be <schema>.<table> (letters, digits, underscores)")
                parts = ["", ""]
            schema_and_table[setting] = parts
        contains_personal_data = source_settings.get("contains_personal_data", False)
        if not isinstance(contains_personal_data, bool):
            problems.append("'contains_personal_data' must be true or false")

        # Column lists: the contract, optional columns, and each unique key.
        column_lists = {"fields": source_settings["fields"],
                        "optional_fields": source_settings.get("optional_fields", [])}
        raw_unique_keys = source_settings.get("unique_keys", [])
        if not isinstance(raw_unique_keys, list):
            problems.append("'unique_keys' must be a list of column lists")
            raw_unique_keys = []
        column_lists.update({f"unique_keys[{position}]": key for position, key in enumerate(raw_unique_keys)})
        for setting, column_names in column_lists.items():
            may_be_empty = setting == "optional_fields"
            if (not isinstance(column_names, list) or (not column_names and not may_be_empty)
                    or not all(isinstance(column, str) and re.fullmatch(self.NAME_PATTERN, column)
                               for column in column_names)):
                problems.append(f"'{setting}' must be a {'' if may_be_empty else 'non-empty '}list of column names")
                column_lists[setting] = []
        fields, optional_fields = tuple(column_lists["fields"]), tuple(column_lists["optional_fields"])
        unique_keys = tuple(tuple(column_lists[f"unique_keys[{position}]"])
                            for position in range(len(raw_unique_keys)))

        history = source_settings.get("history")
        if history is not None and history not in self.HISTORY_MODES:
            problems.append(f"history '{history}' must be one of {', '.join(self.HISTORY_MODES)}")
        snapshot_date = SourceDefinition.SNAPSHOT_DATE_COLUMN
        columns = fields + optional_fields + ((snapshot_date,) if history == "snapshot" else ())
        problems += [f"unique_keys: '{column}' is not a column of this source"
                     for key in unique_keys for column in key if column not in columns]
        history_key = next((key for key in unique_keys if snapshot_date in key), None)
        if history == "snapshot" and history_key is None:
            problems.append(f"history snapshot needs a unique key that includes {snapshot_date}")
        required = source_settings.get("required", True)
        rebuild_curated_on_change = source_settings.get("rebuild_curated_on_change", True)
        for setting, value in (("required", required), ("rebuild_curated_on_change", rebuild_curated_on_change)):
            if not isinstance(value, bool):
                problems.append(f"'{setting}' must be true or false")

        # Name -> text mappings: column types, row rules, derived columns.
        mappings = {}
        for setting in ("types", "checks", "derived_columns"):
            mapping = source_settings.get(setting, {})
            if (not isinstance(mapping, dict)
                    or not all(isinstance(name, str) and re.fullmatch(self.NAME_PATTERN, name)
                               and isinstance(text, str) and text.strip() for name, text in mapping.items())):
                problems.append(f"'{setting}' must map names (letters, digits, underscores) to non-empty text")
                mapping = {}
            mappings[setting] = dict(mapping)
        for column, column_type in mappings["types"].items():
            if column not in columns:
                problems.append(f"types: '{column}' is not in fields or optional_fields")
            if not re.fullmatch(self.COLUMN_TYPE_PATTERN, column_type):
                problems.append(f"types: '{column_type}' for '{column}' is not a supported type")

        conforms_to = source_settings.get("conforms_to")
        if conforms_to is not None and conforms_to not in self.CONFORMED_RECORD_TYPES:
            problems.append(f"conforms_to '{conforms_to}' must be one of {', '.join(self.CONFORMED_RECORD_TYPES)}")
        if conforms_to == "stop_event" and "quarantine_table" not in source_settings:
            problems.append("a stop_event source needs a quarantine_table for its unusable rows")
        cleansing = source_settings.get("cleansing")
        if source_type == "event":
            problems += self.find_cleansing_problems(cleansing, source_settings)
        cluster_by = source_settings.get("cluster_by", [])
        if (not isinstance(cluster_by, list)
                or not all(isinstance(column, str) and re.fullmatch(self.NAME_PATTERN, column) for column in cluster_by)):
            problems.append("'cluster_by' must be a list of column names")
            cluster_by = []
        client_from_file_prefix = source_settings.get("client_from_file_prefix", {})
        if "client_from_file_prefix" in source_settings:
            problems += [f"client_from_file_prefix {problem}"
                         for problem in self.find_file_prefix_problems(client_from_file_prefix)]
        if problems:
            return None, problems
        return SourceDefinition(
            name=source_name, type=source_type, path=source_settings["path"].strip("/"),
            file_pattern=source_settings["file_pattern"], format=source_settings["format"],
            raw_schema=schema_and_table["raw_table"][0], raw_table_name=schema_and_table["raw_table"][1],
            cleansed_schema=schema_and_table["cleansed_table"][0],
            cleansed_table_name=schema_and_table["cleansed_table"][1],
            fields=fields, optional_fields=optional_fields, columns=columns, required=required,
            types=mappings["types"], unique_keys=unique_keys, checks=mappings["checks"],
            derived_columns=mappings["derived_columns"], history=history,
            history_key_columns=tuple(column for column in history_key or () if column != snapshot_date),
            client_from_file_prefix=dict(client_from_file_prefix),
            contains_personal_data=contains_personal_data, rebuild_curated_on_change=rebuild_curated_on_change,
            quarantine_schema=schema_and_table["quarantine_table"][0],
            quarantine_table_name=schema_and_table["quarantine_table"][1],
            conforms_to=conforms_to, cluster_by=tuple(cluster_by), cleansing=dict(cleansing or {})), []

    def find_cleansing_problems(self, cleansing, source_settings: dict) -> List[str]:
        """Check an event source's cleansing block; return what is wrong (empty list: valid).

        A stop_event feed maps its raw fields onto stop_event columns and may switch on the
        built-in fixes (stop_id.pad_to, stop_id.infer_from_gps, timestamp.fallback_date_from_trip_id);
        any other event feed lists its deduplication keys and the columns it keeps. Every raw
        field named must be in the source's fields.
        """
        if not isinstance(cleansing, dict):
            return ["'cleansing' is missing: an event source says how silver cleans it"]
        fields = source_settings.get("fields", [])
        stop_event = source_settings.get("conforms_to") == "stop_event"
        allowed_settings = self.STOP_EVENT_CLEANSING_SETTINGS if stop_event else self.EVENT_TABLE_CLEANSING_SETTINGS
        problems = [f"cleansing: '{setting}' is not a known setting" for setting in cleansing
                    if setting not in allowed_settings]
        timestamp = cleansing.get("timestamp")
        if (not isinstance(timestamp, dict) or timestamp.get("column") not in fields
                or timestamp.get("zone") not in self.TIMESTAMP_ZONES):
            problems.append(f"cleansing.timestamp needs a column from fields and a zone ({', '.join(self.TIMESTAMP_ZONES)})")
        if stop_event:
            columns = cleansing.get("columns")
            if not isinstance(columns, dict):
                return problems + ["cleansing.columns must map stop_event columns to raw fields"]
            problems += [f"cleansing.columns: '{column}' is not a stop_event column"
                         for column in columns if column not in self.STOP_EVENT_MAPPABLE_COLUMNS]
            problems += [f"cleansing.columns: '{raw_field}' is not in fields"
                         for raw_field in columns.values() if raw_field not in fields]
            required_columns = {"vehicle_id", "stop_id", "boardings", "alightings"}
            if "client_from_file_prefix" not in source_settings:
                required_columns.add("client_code")
            problems += [f"cleansing.columns needs '{column}'" for column in sorted(required_columns - set(columns))]
            for alternatives in (("route_id", "route_name"), ("trip_id", "run_number")):
                if not any(column in columns for column in alternatives):
                    problems.append(f"cleansing.columns needs one of {' or '.join(alternatives)}")
            event_key = cleansing.get("event_key")
            if (not isinstance(event_key, dict) or not isinstance(event_key.get("columns"), list)
                    or not event_key["columns"]):
                problems.append("cleansing.event_key needs columns: what identifies one stop visit")
            stop_id_fixes = cleansing.get("stop_id", {})
            if (not isinstance(stop_id_fixes, dict) or set(stop_id_fixes) - {"pad_to", "infer_from_gps"}
                    or not isinstance(stop_id_fixes.get("pad_to", 1), int)
                    or not set(stop_id_fixes.get("infer_from_gps") or {"latitude", "longitude"}) == {"latitude", "longitude"}):
                problems.append("cleansing.stop_id may set pad_to (a length) and infer_from_gps (latitude, longitude)")
            fallback = timestamp.get("fallback_date_from_trip_id") if isinstance(timestamp, dict) else None
            if fallback is not None and (not isinstance(fallback, dict) or set(fallback) != {"pattern", "format"}):
                problems.append("cleansing.timestamp.fallback_date_from_trip_id needs pattern and format")
            problems += [f"cleansing.announced_new_fields: '{field_name}' is not in fields"
                         for field_name in cleansing.get("announced_new_fields", []) if field_name not in fields]
        else:
            deduplicate = cleansing.get("deduplicate")
            if (not isinstance(deduplicate, list) or not deduplicate
                    or not all(isinstance(step, dict) and step.get("check") and step.get("key") for step in deduplicate)):
                problems.append("cleansing.deduplicate must list steps, each with a check name and a key")
            if not isinstance(cleansing.get("keep_columns"), list) or not cleansing["keep_columns"]:
                problems.append("cleansing.keep_columns must list the columns of the cleansed table")
            problems += [f"cleansing.types: '{column}' is not in fields"
                         for column in cleansing.get("types", {}) if column not in fields]
        return problems

    def find_file_prefix_problems(self, file_prefixes) -> List[str]:
        """Check a file-name-prefix -> client_code mapping; return what is wrong (empty list: valid).

        Overlapping prefixes are rejected: a file matching two of them would have two owners.
        """
        if not isinstance(file_prefixes, dict) or not file_prefixes:
            return ["must be a non-empty mapping of file name prefix to client_code"]
        problems = []
        for prefix, client_code in file_prefixes.items():
            if not isinstance(prefix, str) or not prefix.strip() or "/" in prefix:
                problems.append(f"prefix {prefix!r} must be a non-empty file name start without '/'")
            if not isinstance(client_code, str) or not re.fullmatch(self.NAME_PATTERN, client_code):
                problems.append(f"client_code {client_code!r} for prefix {prefix!r} must be letters, digits "
                                f"and underscores")
        if not problems:
            problems += [f"prefix '{longer}' also starts with '{shorter}', so its files would have two clients"
                         for shorter in file_prefixes for longer in file_prefixes
                         if shorter != longer and longer.startswith(shorter)]
        return problems
