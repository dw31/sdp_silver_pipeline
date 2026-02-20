"""Configuration loader for the SDP Multi-Silver pipeline.

Parses YAML pipeline config and JSON schema files, validates required fields,
resolves defaults, and returns typed dicts for use by pipeline source files.
"""

import json
import os

import yaml


_REQUIRED_PIPELINE_FIELDS = {"name", "catalog", "schema", "bronze_table", "schema_file"}
_REQUIRED_SILVER_LAYER_FIELDS = {"table_name"}
_VALID_ACTIONS = {"warn", "drop", "fail"}
_VALID_TRANSFORMATION_TYPES = {
    "derive_column",
    "filter",
    "add_metadata",
    "drop_column",
    "rename_column",
}
_VALID_STRATEGIES = {"keep_latest", "keep_earliest", "keep_max", "keep_min"}
_VALID_DIRECTIONS = {"ASC", "DESC"}


class ConfigValidationError(Exception):
    """Raised when configuration validation fails."""


def load_config(path: str) -> dict:
    """Load and validate a YAML pipeline configuration file.

    Args:
        path: Absolute or relative path to the YAML config file.

    Returns:
        Validated configuration dict with defaults resolved.

    Raises:
        ConfigValidationError: If required fields are missing or invalid.
        FileNotFoundError: If the config file does not exist.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"Config file not found: {path}")

    with open(path, "r") as f:
        config = yaml.safe_load(f)

    if not isinstance(config, dict):
        raise ConfigValidationError("Config file must contain a YAML mapping at the top level.")

    _validate_pipeline_section(config)
    _validate_silver_a(config)
    _validate_silver_b(config)
    _validate_silver_c(config)

    return config


def load_schema(path: str) -> dict:
    """Load and validate a JSON schema file.

    Args:
        path: Absolute or relative path to the JSON schema file.

    Returns:
        Validated schema dict.

    Raises:
        ConfigValidationError: If required fields are missing or invalid.
        FileNotFoundError: If the schema file does not exist.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"Schema file not found: {path}")

    with open(path, "r") as f:
        schema = json.load(f)

    if not isinstance(schema, dict):
        raise ConfigValidationError("Schema file must contain a JSON object at the top level.")

    _validate_schema_silver_a(schema)

    return schema


def _validate_pipeline_section(config: dict) -> None:
    if "pipeline" not in config:
        raise ConfigValidationError("Config must contain a 'pipeline' section.")

    pipeline = config["pipeline"]
    missing = _REQUIRED_PIPELINE_FIELDS - set(pipeline.keys())
    if missing:
        raise ConfigValidationError(
            f"Pipeline section missing required fields: {', '.join(sorted(missing))}"
        )


def _validate_silver_a(config: dict) -> None:
    if "silver_a" not in config:
        raise ConfigValidationError("Config must contain a 'silver_a' section.")

    silver_a = config["silver_a"]
    _validate_silver_common(silver_a, "silver_a")
    _validate_expectations(silver_a.get("expectations", []), "silver_a")

    quarantine = silver_a.get("quarantine", {})
    if quarantine.get("enabled") and "table_name" not in quarantine:
        raise ConfigValidationError(
            "silver_a.quarantine requires 'table_name' when enabled."
        )


def _validate_silver_b(config: dict) -> None:
    if "silver_b" not in config:
        raise ConfigValidationError("Config must contain a 'silver_b' section.")

    silver_b = config["silver_b"]
    _validate_silver_common(silver_b, "silver_b")
    _validate_expectations(silver_b.get("expectations", []), "silver_b")
    _validate_transformations(silver_b.get("transformations", []))


def _validate_silver_c(config: dict) -> None:
    if "silver_c" not in config:
        raise ConfigValidationError("Config must contain a 'silver_c' section.")

    silver_c = config["silver_c"]
    _validate_silver_common(silver_c, "silver_c")
    _validate_expectations(silver_c.get("expectations", []), "silver_c")
    _validate_deduplication(silver_c.get("deduplication", {}))


def _validate_silver_common(section: dict, layer_name: str) -> None:
    missing = _REQUIRED_SILVER_LAYER_FIELDS - set(section.keys())
    if missing:
        raise ConfigValidationError(
            f"{layer_name} missing required fields: {', '.join(sorted(missing))}"
        )

    cluster_by = section.get("cluster_by")
    if cluster_by is not None:
        if not isinstance(cluster_by, list) or len(cluster_by) > 4:
            raise ConfigValidationError(
                f"{layer_name}.cluster_by must be a list of at most 4 columns."
            )


def _validate_expectations(expectations: list, layer_name: str) -> None:
    if not isinstance(expectations, list):
        raise ConfigValidationError(f"{layer_name}.expectations must be a list.")

    for i, exp in enumerate(expectations):
        if not isinstance(exp, dict):
            raise ConfigValidationError(
                f"{layer_name}.expectations[{i}] must be a mapping."
            )
        for field in ("name", "expression", "action"):
            if field not in exp:
                raise ConfigValidationError(
                    f"{layer_name}.expectations[{i}] missing required field: '{field}'"
                )
        if exp["action"] not in _VALID_ACTIONS:
            raise ConfigValidationError(
                f"{layer_name}.expectations[{i}].action must be one of "
                f"{sorted(_VALID_ACTIONS)}, got '{exp['action']}'"
            )


def _validate_transformations(transformations: list) -> None:
    if not isinstance(transformations, list):
        raise ConfigValidationError("silver_b.transformations must be a list.")

    for i, t in enumerate(transformations):
        if not isinstance(t, dict):
            raise ConfigValidationError(
                f"silver_b.transformations[{i}] must be a mapping."
            )
        t_type = t.get("type")
        if t_type not in _VALID_TRANSFORMATION_TYPES:
            raise ConfigValidationError(
                f"silver_b.transformations[{i}].type must be one of "
                f"{sorted(_VALID_TRANSFORMATION_TYPES)}, got '{t_type}'"
            )

        if t_type == "derive_column":
            if "name" not in t or "expression" not in t:
                raise ConfigValidationError(
                    f"silver_b.transformations[{i}] (derive_column) requires 'name' and 'expression'."
                )
        elif t_type == "filter":
            if "condition" not in t:
                raise ConfigValidationError(
                    f"silver_b.transformations[{i}] (filter) requires 'condition'."
                )
        elif t_type == "add_metadata":
            if "columns" not in t:
                raise ConfigValidationError(
                    f"silver_b.transformations[{i}] (add_metadata) requires 'columns'."
                )
        elif t_type == "drop_column":
            if "name" not in t:
                raise ConfigValidationError(
                    f"silver_b.transformations[{i}] (drop_column) requires 'name'."
                )
        elif t_type == "rename_column":
            if "old_name" not in t or "new_name" not in t:
                raise ConfigValidationError(
                    f"silver_b.transformations[{i}] (rename_column) requires 'old_name' and 'new_name'."
                )


def _validate_deduplication(dedup: dict) -> None:
    if not dedup:
        raise ConfigValidationError("silver_c.deduplication section is required.")

    for field in ("key_columns", "order_by", "strategy"):
        if field not in dedup:
            raise ConfigValidationError(
                f"silver_c.deduplication missing required field: '{field}'"
            )

    if not isinstance(dedup["key_columns"], list) or not dedup["key_columns"]:
        raise ConfigValidationError(
            "silver_c.deduplication.key_columns must be a non-empty list."
        )

    if dedup["strategy"] not in _VALID_STRATEGIES:
        raise ConfigValidationError(
            f"silver_c.deduplication.strategy must be one of "
            f"{sorted(_VALID_STRATEGIES)}, got '{dedup['strategy']}'"
        )

    if not isinstance(dedup["order_by"], list) or not dedup["order_by"]:
        raise ConfigValidationError(
            "silver_c.deduplication.order_by must be a non-empty list."
        )

    for i, entry in enumerate(dedup["order_by"]):
        if "column" not in entry:
            raise ConfigValidationError(
                f"silver_c.deduplication.order_by[{i}] missing 'column'."
            )
        direction = entry.get("direction", "ASC")
        if direction not in _VALID_DIRECTIONS:
            raise ConfigValidationError(
                f"silver_c.deduplication.order_by[{i}].direction must be ASC or DESC, "
                f"got '{direction}'"
            )


def _validate_schema_silver_a(schema: dict) -> None:
    if "silver_a" not in schema:
        raise ConfigValidationError("Schema file must contain a 'silver_a' section.")

    silver_a = schema["silver_a"]
    if not isinstance(silver_a, list):
        raise ConfigValidationError("Schema silver_a must be an array of column definitions.")

    for i, col in enumerate(silver_a):
        for field in ("name", "source_column", "data_type"):
            if field not in col:
                raise ConfigValidationError(
                    f"Schema silver_a[{i}] missing required field: '{field}'"
                )
