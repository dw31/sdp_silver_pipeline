"""Tests for lib/transformers.py."""

from datetime import date

import pytest
from pyspark.testing import assertDataFrameEqual

from lib.transformers import apply_transformations


class TestDeriveColumn:
    def test_adds_derived_column(self, spark):
        df = spark.createDataFrame(
            [(date(2024, 3, 15),)], ["order_date"]
        )
        transformations = [
            {"type": "derive_column", "name": "order_year", "expression": "year(order_date)"}
        ]
        result = apply_transformations(df, transformations)
        assert "order_year" in result.columns
        assert result.collect()[0]["order_year"] == 2024

    def test_derived_column_with_case_expression(self, spark):
        df = spark.createDataFrame(
            [(50.0,), (500.0,), (2000.0,)], ["order_amount"]
        )
        transformations = [
            {
                "type": "derive_column",
                "name": "amount_bucket",
                "expression": (
                    "CASE "
                    "WHEN order_amount < 100 THEN 'Small' "
                    "WHEN order_amount < 1000 THEN 'Medium' "
                    "ELSE 'Large' END"
                ),
            }
        ]
        result = apply_transformations(df, transformations)
        buckets = [r["amount_bucket"] for r in result.collect()]
        assert buckets == ["Small", "Medium", "Large"]


class TestFilter:
    def test_filters_rows(self, spark):
        df = spark.createDataFrame(
            [("Active",), ("Cancelled",), ("Pending",)], ["order_status"]
        )
        transformations = [
            {"type": "filter", "condition": "order_status != 'Cancelled'"}
        ]
        result = apply_transformations(df, transformations)
        assert result.count() == 2
        statuses = {r["order_status"] for r in result.collect()}
        assert statuses == {"Active", "Pending"}

    def test_filter_removes_all(self, spark):
        df = spark.createDataFrame([(1,), (2,)], ["id"])
        transformations = [{"type": "filter", "condition": "id > 100"}]
        result = apply_transformations(df, transformations)
        assert result.count() == 0


class TestAddMetadata:
    def test_adds_metadata_columns(self, spark):
        df = spark.createDataFrame([(1,)], ["id"])
        transformations = [
            {
                "type": "add_metadata",
                "columns": [
                    {"name": "_processed_at", "expression": "current_timestamp()"},
                ],
            }
        ]
        result = apply_transformations(df, transformations)
        assert "_processed_at" in result.columns
        row = result.collect()[0]
        assert row["_processed_at"] is not None

    def test_adds_multiple_metadata_columns(self, spark):
        df = spark.createDataFrame([(1,)], ["id"])
        transformations = [
            {
                "type": "add_metadata",
                "columns": [
                    {"name": "_run_id", "expression": "uuid()"},
                    {"name": "_processed_at", "expression": "current_timestamp()"},
                ],
            }
        ]
        result = apply_transformations(df, transformations)
        assert "_run_id" in result.columns
        assert "_processed_at" in result.columns


class TestDropColumn:
    def test_drops_column(self, spark):
        df = spark.createDataFrame([(1, "val")], ["id", "to_drop"])
        transformations = [{"type": "drop_column", "name": "to_drop"}]
        result = apply_transformations(df, transformations)
        assert result.columns == ["id"]


class TestRenameColumn:
    def test_renames_column(self, spark):
        df = spark.createDataFrame([(1,)], ["old_name"])
        transformations = [
            {"type": "rename_column", "old_name": "old_name", "new_name": "new_name"}
        ]
        result = apply_transformations(df, transformations)
        assert result.columns == ["new_name"]


class TestSequentialApplication:
    def test_transformations_applied_in_order(self, spark):
        df = spark.createDataFrame(
            [
                (date(2024, 3, 15), 50.0, "Active"),
                (date(2024, 6, 20), 500.0, "Cancelled"),
                (date(2024, 9, 1), 2000.0, "Active"),
            ],
            ["order_date", "order_amount", "order_status"],
        )
        transformations = [
            {
                "type": "derive_column",
                "name": "order_year",
                "expression": "year(order_date)",
            },
            {
                "type": "derive_column",
                "name": "amount_bucket",
                "expression": (
                    "CASE WHEN order_amount < 100 THEN 'Small' "
                    "WHEN order_amount < 1000 THEN 'Medium' "
                    "ELSE 'Large' END"
                ),
            },
            {
                "type": "filter",
                "condition": "order_status != 'Cancelled'",
            },
        ]
        result = apply_transformations(df, transformations)

        assert result.count() == 2
        assert "order_year" in result.columns
        assert "amount_bucket" in result.columns

        rows = result.collect()
        years = {r["order_year"] for r in rows}
        assert years == {2024}

    def test_empty_transformations(self, spark):
        df = spark.createDataFrame([(1, "a")], ["id", "val"])
        result = apply_transformations(df, [])
        assertDataFrameEqual(result, df)


class TestUnsupportedType:
    def test_raises_on_unknown_type(self, spark):
        df = spark.createDataFrame([(1,)], ["id"])
        transformations = [{"type": "unknown_type"}]
        with pytest.raises(ValueError, match="unknown_type"):
            apply_transformations(df, transformations)
