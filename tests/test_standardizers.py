"""Tests for lib/standardizers.py."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql import Row
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from lib.standardizers import standardize_dataframe


class TestColumnRenaming:
    def test_renames_single_column(self, spark):
        df = spark.createDataFrame([("ORD001",)], ["ord_id"])
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"}
        ]
        result = standardize_dataframe(df, schema_config)
        assert result.columns == ["order_id"]

    def test_renames_multiple_columns(self, spark):
        df = spark.createDataFrame(
            [("ORD001", "CUST001")], ["ord_id", "cust_id"]
        )
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"},
            {"name": "customer_id", "source_column": "cust_id", "data_type": "STRING"},
        ]
        result = standardize_dataframe(df, schema_config)
        assert result.columns == ["order_id", "customer_id"]


class TestTypeCasting:
    def test_casts_string_to_decimal(self, spark):
        df = spark.createDataFrame([("99.95",)], ["ord_amt"])
        schema_config = [
            {
                "name": "order_amount",
                "source_column": "ord_amt",
                "data_type": "DECIMAL(10,2)",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_amount"] == Decimal("99.95")

    def test_invalid_cast_returns_null(self, spark):
        df = spark.createDataFrame([("not_a_number",)], ["ord_amt"])
        schema_config = [
            {
                "name": "order_amount",
                "source_column": "ord_amt",
                "data_type": "DECIMAL(10,2)",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_amount"] is None


class TestFormatParsing:
    def test_date_format_parsing(self, spark):
        df = spark.createDataFrame([("2024-01-15",)], ["ord_dt"])
        schema_config = [
            {
                "name": "order_date",
                "source_column": "ord_dt",
                "data_type": "DATE",
                "format": "yyyy-MM-dd",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_date"] == date(2024, 1, 15)

    def test_timestamp_format_parsing(self, spark):
        df = spark.createDataFrame([("2024-01-15T10:30:00",)], ["ts"])
        schema_config = [
            {
                "name": "created_timestamp",
                "source_column": "ts",
                "data_type": "TIMESTAMP",
                "format": "yyyy-MM-dd'T'HH:mm:ss",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert isinstance(row["created_timestamp"], datetime)
        assert row["created_timestamp"].year == 2024

    def test_invalid_date_returns_null(self, spark):
        df = spark.createDataFrame([("not_a_date",)], ["ord_dt"])
        schema_config = [
            {
                "name": "order_date",
                "source_column": "ord_dt",
                "data_type": "DATE",
                "format": "yyyy-MM-dd",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_date"] is None


class TestValueMapping:
    def test_maps_coded_values(self, spark):
        df = spark.createDataFrame([("A",), ("C",), ("P",)], ["status_cd"])
        schema_config = [
            {
                "name": "order_status",
                "source_column": "status_cd",
                "data_type": "STRING",
                "format": {
                    "type": "map",
                    "mapping": {"A": "Active", "C": "Cancelled", "P": "Pending"},
                },
            }
        ]
        result = standardize_dataframe(df, schema_config)
        rows = [r["order_status"] for r in result.collect()]
        assert rows == ["Active", "Cancelled", "Pending"]

    def test_unmapped_value_returns_null(self, spark):
        df = spark.createDataFrame([("X",)], ["status_cd"])
        schema_config = [
            {
                "name": "order_status",
                "source_column": "status_cd",
                "data_type": "STRING",
                "format": {
                    "type": "map",
                    "mapping": {"A": "Active", "C": "Cancelled"},
                },
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_status"] is None


class TestColumnPruning:
    def test_drops_unlisted_columns(self, spark):
        df = spark.createDataFrame(
            [("ORD001", "extra_val", "another")],
            ["ord_id", "extra_col", "another_col"],
        )
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"}
        ]
        result = standardize_dataframe(df, schema_config)
        assert result.columns == ["order_id"]
        assert result.count() == 1


class TestNullHandling:
    def test_null_source_value_preserved(self, spark):
        schema = StructType([StructField("ord_id", StringType(), True)])
        df = spark.createDataFrame([Row(ord_id=None)], schema=schema)
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"}
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_id"] is None

    def test_null_with_date_format(self, spark):
        schema = StructType([StructField("ord_dt", StringType(), True)])
        df = spark.createDataFrame([Row(ord_dt=None)], schema=schema)
        schema_config = [
            {
                "name": "order_date",
                "source_column": "ord_dt",
                "data_type": "DATE",
                "format": "yyyy-MM-dd",
            }
        ]
        result = standardize_dataframe(df, schema_config)
        row = result.collect()[0]
        assert row["order_date"] is None


class TestEndToEnd:
    def test_full_standardization(self, spark):
        df = spark.createDataFrame(
            [("ORD001", "99.95", "2024-01-15", "A", "2024-01-15T10:30:00")],
            ["ord_id", "ord_amt", "ord_dt", "status_cd", "_created_ts"],
        )
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"},
            {
                "name": "order_amount",
                "source_column": "ord_amt",
                "data_type": "DECIMAL(10,2)",
            },
            {
                "name": "order_date",
                "source_column": "ord_dt",
                "data_type": "DATE",
                "format": "yyyy-MM-dd",
            },
            {
                "name": "order_status",
                "source_column": "status_cd",
                "data_type": "STRING",
                "format": {
                    "type": "map",
                    "mapping": {"A": "Active", "C": "Cancelled", "P": "Pending"},
                },
            },
            {
                "name": "created_timestamp",
                "source_column": "_created_ts",
                "data_type": "TIMESTAMP",
                "format": "yyyy-MM-dd'T'HH:mm:ss",
            },
        ]
        result = standardize_dataframe(df, schema_config)

        assert result.columns == [
            "order_id",
            "order_amount",
            "order_date",
            "order_status",
            "created_timestamp",
        ]

        row = result.collect()[0]
        assert row["order_id"] == "ORD001"
        assert row["order_amount"] == Decimal("99.95")
        assert row["order_date"] == date(2024, 1, 15)
        assert row["order_status"] == "Active"
        assert row["created_timestamp"].year == 2024

    def test_schema_validation_with_assert(self, spark):
        df = spark.createDataFrame([("ORD001", "99.95")], ["ord_id", "ord_amt"])
        schema_config = [
            {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"},
            {
                "name": "order_amount",
                "source_column": "ord_amt",
                "data_type": "DECIMAL(10,2)",
            },
        ]
        result = standardize_dataframe(df, schema_config)
        expected = spark.createDataFrame(
            [("ORD001", Decimal("99.95"))], ["order_id", "order_amount"]
        )
        assertSchemaEqual(result.schema, expected.schema)
        assertDataFrameEqual(result, expected)
