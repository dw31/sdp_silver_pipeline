"""Integration tests for the SDP Silver pipeline.

Tests the full Bronze -> Silver A -> Silver B -> Silver C flow using
library functions directly (without SDP decorators, which require
a Databricks runtime). Validates end-to-end correctness, schema
integrity, and data quality.
"""

from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from lib.standardizers import standardize_dataframe
from lib.transformers import apply_transformations
from lib.deduplicators import deduplicate_dataframe
from lib.expectations import build_expectation_dicts, build_quarantine_filter


@pytest.fixture
def bronze_data(spark):
    """Simulate a Bronze table with raw customer order data."""
    return spark.createDataFrame(
        [
            ("ORD001", "CUST001", "2024-01-15", "99.95", "A", "2024-01-15T10:30:00"),
            ("ORD002", "CUST002", "2024-03-20", "500.00", "C", "2024-03-20T14:00:00"),
            ("ORD003", "CUST001", "2024-06-01", "1500.50", "P", "2024-06-01T09:15:00"),
            ("ORD001", "CUST001", "2024-01-15", "99.95", "A", "2024-01-15T12:00:00"),
            (None, "CUST003", "2024-07-10", "25.00", "A", "2024-07-10T08:00:00"),
            ("ORD005", "CUST004", "bad_date", "-10.00", "X", "2024-08-01T11:00:00"),
        ],
        ["ord_id", "cust_id", "ord_dt", "ord_amt", "status_cd", "_created_ts"],
    )


@pytest.fixture
def schema_config():
    return [
        {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"},
        {"name": "customer_id", "source_column": "cust_id", "data_type": "STRING"},
        {
            "name": "order_date",
            "source_column": "ord_dt",
            "data_type": "DATE",
            "format": "yyyy-MM-dd",
        },
        {
            "name": "order_amount",
            "source_column": "ord_amt",
            "data_type": "DECIMAL(10,2)",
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


@pytest.fixture
def transformations_config():
    return [
        {
            "type": "derive_column",
            "name": "order_year",
            "expression": "year(order_date)",
        },
        {
            "type": "derive_column",
            "name": "order_quarter",
            "expression": "concat('Q', quarter(order_date))",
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


@pytest.fixture
def dedup_config():
    return {
        "key_columns": ["order_id"],
        "order_by": [{"column": "created_timestamp", "direction": "DESC"}],
        "strategy": "keep_latest",
    }


class TestSilverALayer:
    def test_standardization_produces_correct_columns(self, spark, bronze_data, schema_config):
        result = standardize_dataframe(bronze_data, schema_config)
        assert result.columns == [
            "order_id", "customer_id", "order_date",
            "order_amount", "order_status", "created_timestamp",
        ]

    def test_standardization_preserves_row_count(self, spark, bronze_data, schema_config):
        result = standardize_dataframe(bronze_data, schema_config)
        assert result.count() == bronze_data.count()

    def test_value_mapping_applied(self, spark, bronze_data, schema_config):
        result = standardize_dataframe(bronze_data, schema_config)
        statuses = {r["order_status"] for r in result.collect()}
        assert "Active" in statuses
        assert "Cancelled" in statuses
        assert "Pending" in statuses


class TestSilverBLayer:
    def test_transformations_add_derived_columns(
        self, spark, bronze_data, schema_config, transformations_config
    ):
        silver_a = standardize_dataframe(bronze_data, schema_config)
        result = apply_transformations(silver_a, transformations_config)
        assert "order_year" in result.columns
        assert "order_quarter" in result.columns
        assert "amount_bucket" in result.columns

    def test_filter_removes_cancelled_orders(
        self, spark, bronze_data, schema_config, transformations_config
    ):
        silver_a = standardize_dataframe(bronze_data, schema_config)
        result = apply_transformations(silver_a, transformations_config)
        statuses = {r["order_status"] for r in result.collect()}
        assert "Cancelled" not in statuses


class TestSilverCLayer:
    def test_deduplication_removes_duplicates(
        self, spark, bronze_data, schema_config, transformations_config, dedup_config
    ):
        silver_a = standardize_dataframe(bronze_data, schema_config)
        silver_b = apply_transformations(silver_a, transformations_config)
        result = deduplicate_dataframe(
            silver_b,
            dedup_config["key_columns"],
            dedup_config["order_by"],
            dedup_config["strategy"],
        )
        order_ids = [r["order_id"] for r in result.collect()]
        assert len(order_ids) == len(set(order_ids)), "Duplicate order_ids found in Silver C"

    def test_keep_latest_retains_correct_record(
        self, spark, bronze_data, schema_config, transformations_config, dedup_config
    ):
        silver_a = standardize_dataframe(bronze_data, schema_config)
        silver_b = apply_transformations(silver_a, transformations_config)
        result = deduplicate_dataframe(
            silver_b,
            dedup_config["key_columns"],
            dedup_config["order_by"],
            dedup_config["strategy"],
        )
        ord001 = result.filter("order_id = 'ORD001'").collect()
        assert len(ord001) == 1
        # The later timestamp (12:00:00) should win over (10:30:00)
        assert ord001[0]["created_timestamp"].hour == 12


class TestEndToEndFlow:
    def test_full_pipeline_produces_clean_output(
        self, spark, bronze_data, schema_config, transformations_config, dedup_config
    ):
        # Silver A
        silver_a = standardize_dataframe(bronze_data, schema_config)
        assert silver_a.count() == 6

        # Silver B
        silver_b = apply_transformations(silver_a, transformations_config)
        # Cancelled (1 row) and null-status (1 row, null != 'Cancelled' is null/falsy) filtered out
        assert silver_b.count() == 4

        # Silver C
        silver_c = deduplicate_dataframe(
            silver_b,
            dedup_config["key_columns"],
            dedup_config["order_by"],
            dedup_config["strategy"],
        )

        # Verify no duplicates among non-null keys
        non_null_ids = [r["order_id"] for r in silver_c.collect() if r["order_id"] is not None]
        assert len(non_null_ids) == len(set(non_null_ids)), "Duplicate order_ids found"


class TestQuarantineFlow:
    def test_quarantine_captures_bad_records(self, spark, bronze_data, schema_config):
        silver_a = standardize_dataframe(bronze_data, schema_config)

        expectations = [
            {"name": "valid_order_id", "expression": "order_id IS NOT NULL", "action": "drop"},
            {
                "name": "valid_amount",
                "expression": "order_amount IS NOT NULL AND order_amount >= 0",
                "action": "drop",
            },
        ]
        exp_dicts = build_expectation_dicts(expectations)
        quarantine_filter = build_quarantine_filter(exp_dicts["drop"])

        quarantined = silver_a.filter(quarantine_filter)
        valid = silver_a.filter(~quarantine_filter)

        assert quarantined.count() > 0
        assert valid.count() < silver_a.count()
        assert quarantined.count() + valid.count() == silver_a.count()


class TestExpectationIntegration:
    def test_expectations_grouped_correctly(self):
        expectations = [
            {"name": "valid_id", "expression": "order_id IS NOT NULL", "action": "drop"},
            {"name": "valid_amt", "expression": "order_amount >= 0", "action": "drop"},
            {"name": "valid_status", "expression": "order_status IN ('Active', 'Cancelled', 'Pending')", "action": "warn"},
        ]
        result = build_expectation_dicts(expectations)
        assert len(result["drop"]) == 2
        assert len(result["warn"]) == 1
        assert len(result["fail"]) == 0
