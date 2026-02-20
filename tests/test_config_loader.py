"""Tests for lib/config_loader.py."""

import json
import os
import tempfile

import pytest
import yaml

from lib.config_loader import (
    ConfigValidationError,
    load_config,
    load_schema,
)


def _write_yaml(data: dict, path: str) -> str:
    with open(path, "w") as f:
        yaml.dump(data, f)
    return path


def _write_json(data: dict, path: str) -> str:
    with open(path, "w") as f:
        json.dump(data, f)
    return path


def _minimal_config() -> dict:
    return {
        "pipeline": {
            "name": "test_pipeline",
            "catalog": "main",
            "schema": "test",
            "bronze_table": "raw_data",
            "schema_file": "test_schema.json",
        },
        "silver_a": {
            "table_name": "silver_a_table",
        },
        "silver_b": {
            "table_name": "silver_b_table",
            "transformations": [],
        },
        "silver_c": {
            "table_name": "silver_c_table",
            "deduplication": {
                "key_columns": ["id"],
                "order_by": [{"column": "ts", "direction": "DESC"}],
                "strategy": "keep_latest",
            },
        },
    }


def _minimal_schema() -> dict:
    return {
        "silver_a": [
            {"name": "id", "source_column": "raw_id", "data_type": "STRING"},
        ],
    }


class TestLoadConfig:
    def test_valid_config(self, tmp_path):
        path = _write_yaml(_minimal_config(), str(tmp_path / "cfg.yml"))
        config = load_config(path)
        assert config["pipeline"]["name"] == "test_pipeline"
        assert config["silver_a"]["table_name"] == "silver_a_table"

    def test_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            load_config("/nonexistent/path.yml")

    def test_missing_pipeline_section(self, tmp_path):
        data = _minimal_config()
        del data["pipeline"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="pipeline"):
            load_config(path)

    def test_missing_pipeline_required_field(self, tmp_path):
        data = _minimal_config()
        del data["pipeline"]["catalog"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="catalog"):
            load_config(path)

    def test_missing_silver_a_section(self, tmp_path):
        data = _minimal_config()
        del data["silver_a"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="silver_a"):
            load_config(path)

    def test_missing_silver_b_section(self, tmp_path):
        data = _minimal_config()
        del data["silver_b"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="silver_b"):
            load_config(path)

    def test_missing_silver_c_section(self, tmp_path):
        data = _minimal_config()
        del data["silver_c"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="silver_c"):
            load_config(path)

    def test_missing_table_name(self, tmp_path):
        data = _minimal_config()
        del data["silver_a"]["table_name"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="table_name"):
            load_config(path)

    def test_cluster_by_too_many_columns(self, tmp_path):
        data = _minimal_config()
        data["silver_a"]["cluster_by"] = ["a", "b", "c", "d", "e"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="cluster_by"):
            load_config(path)

    def test_invalid_expectation_action(self, tmp_path):
        data = _minimal_config()
        data["silver_a"]["expectations"] = [
            {"name": "test", "expression": "x > 0", "action": "invalid"}
        ]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="action"):
            load_config(path)

    def test_expectation_missing_name(self, tmp_path):
        data = _minimal_config()
        data["silver_a"]["expectations"] = [
            {"expression": "x > 0", "action": "warn"}
        ]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="name"):
            load_config(path)

    def test_invalid_transformation_type(self, tmp_path):
        data = _minimal_config()
        data["silver_b"]["transformations"] = [{"type": "unknown"}]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="type"):
            load_config(path)

    def test_derive_column_missing_expression(self, tmp_path):
        data = _minimal_config()
        data["silver_b"]["transformations"] = [
            {"type": "derive_column", "name": "col"}
        ]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="expression"):
            load_config(path)

    def test_filter_missing_condition(self, tmp_path):
        data = _minimal_config()
        data["silver_b"]["transformations"] = [{"type": "filter"}]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="condition"):
            load_config(path)

    def test_add_metadata_missing_columns(self, tmp_path):
        data = _minimal_config()
        data["silver_b"]["transformations"] = [{"type": "add_metadata"}]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="columns"):
            load_config(path)

    def test_rename_column_missing_fields(self, tmp_path):
        data = _minimal_config()
        data["silver_b"]["transformations"] = [
            {"type": "rename_column", "old_name": "a"}
        ]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="new_name"):
            load_config(path)

    def test_missing_deduplication_section(self, tmp_path):
        data = _minimal_config()
        del data["silver_c"]["deduplication"]
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="deduplication"):
            load_config(path)

    def test_invalid_dedup_strategy(self, tmp_path):
        data = _minimal_config()
        data["silver_c"]["deduplication"]["strategy"] = "invalid"
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="strategy"):
            load_config(path)

    def test_dedup_empty_key_columns(self, tmp_path):
        data = _minimal_config()
        data["silver_c"]["deduplication"]["key_columns"] = []
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="key_columns"):
            load_config(path)

    def test_quarantine_enabled_missing_table_name(self, tmp_path):
        data = _minimal_config()
        data["silver_a"]["quarantine"] = {"enabled": True}
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        with pytest.raises(ConfigValidationError, match="quarantine"):
            load_config(path)

    def test_quarantine_enabled_with_table_name(self, tmp_path):
        data = _minimal_config()
        data["silver_a"]["quarantine"] = {
            "enabled": True,
            "table_name": "quarantine_table",
        }
        path = _write_yaml(data, str(tmp_path / "cfg.yml"))
        config = load_config(path)
        assert config["silver_a"]["quarantine"]["table_name"] == "quarantine_table"

    def test_malformed_yaml(self, tmp_path):
        path = str(tmp_path / "bad.yml")
        with open(path, "w") as f:
            f.write("not: valid: yaml: [")
        with pytest.raises(Exception):
            load_config(path)


class TestLoadSchema:
    def test_valid_schema(self, tmp_path):
        path = _write_json(_minimal_schema(), str(tmp_path / "schema.json"))
        schema = load_schema(path)
        assert len(schema["silver_a"]) == 1
        assert schema["silver_a"][0]["name"] == "id"

    def test_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            load_schema("/nonexistent/schema.json")

    def test_missing_silver_a_section(self, tmp_path):
        path = _write_json({}, str(tmp_path / "schema.json"))
        with pytest.raises(ConfigValidationError, match="silver_a"):
            load_schema(path)

    def test_silver_a_not_list(self, tmp_path):
        path = _write_json({"silver_a": "not_a_list"}, str(tmp_path / "schema.json"))
        with pytest.raises(ConfigValidationError, match="array"):
            load_schema(path)

    def test_missing_required_column_field(self, tmp_path):
        schema = {
            "silver_a": [
                {"name": "id", "source_column": "raw_id"}  # missing data_type
            ]
        }
        path = _write_json(schema, str(tmp_path / "schema.json"))
        with pytest.raises(ConfigValidationError, match="data_type"):
            load_schema(path)

    def test_schema_with_optional_silver_b_c(self, tmp_path):
        schema = _minimal_schema()
        schema["silver_b"] = {"output_columns": ["id", "name"]}
        schema["silver_c"] = {"output_columns": ["id"]}
        path = _write_json(schema, str(tmp_path / "schema.json"))
        result = load_schema(path)
        assert result["silver_b"]["output_columns"] == ["id", "name"]

    def test_malformed_json(self, tmp_path):
        path = str(tmp_path / "bad.json")
        with open(path, "w") as f:
            f.write("{bad json")
        with pytest.raises(Exception):
            load_schema(path)
