"""Tests for lib/deduplicators.py."""

import pytest
from pyspark.testing import assertDataFrameEqual

from lib.deduplicators import deduplicate_dataframe


class TestKeepLatest:
    def test_keeps_latest_by_timestamp(self, spark):
        df = spark.createDataFrame(
            [
                ("ORD001", "2024-01-15 10:00:00", 100.0),
                ("ORD001", "2024-01-15 12:00:00", 150.0),
                ("ORD002", "2024-01-15 09:00:00", 200.0),
            ],
            ["order_id", "created_ts", "amount"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["order_id"],
            order_by=[{"column": "created_ts", "direction": "DESC"}],
            strategy="keep_latest",
        )
        assert result.count() == 2
        ord001 = result.filter("order_id = 'ORD001'").collect()[0]
        assert ord001["amount"] == 150.0

    def test_keep_latest_default_direction(self, spark):
        df = spark.createDataFrame(
            [("A", 1), ("A", 3), ("A", 2)], ["id", "val"]
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "val"}],
            strategy="keep_latest",
        )
        assert result.collect()[0]["val"] == 3


class TestKeepEarliest:
    def test_keeps_earliest_by_timestamp(self, spark):
        df = spark.createDataFrame(
            [
                ("ORD001", "2024-01-15 10:00:00", 100.0),
                ("ORD001", "2024-01-15 12:00:00", 150.0),
            ],
            ["order_id", "created_ts", "amount"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["order_id"],
            order_by=[{"column": "created_ts"}],
            strategy="keep_earliest",
        )
        assert result.count() == 1
        assert result.collect()[0]["amount"] == 100.0


class TestKeepMax:
    def test_keeps_max_value(self, spark):
        df = spark.createDataFrame(
            [("A", 10), ("A", 30), ("A", 20), ("B", 5)],
            ["id", "score"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "score"}],
            strategy="keep_max",
        )
        assert result.count() == 2
        a_row = result.filter("id = 'A'").collect()[0]
        assert a_row["score"] == 30


class TestKeepMin:
    def test_keeps_min_value(self, spark):
        df = spark.createDataFrame(
            [("A", 10), ("A", 30), ("A", 20)],
            ["id", "score"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "score"}],
            strategy="keep_min",
        )
        assert result.count() == 1
        assert result.collect()[0]["score"] == 10


class TestCompositeKeys:
    def test_composite_key_deduplication(self, spark):
        df = spark.createDataFrame(
            [
                ("ORD001", "CUST001", 1),
                ("ORD001", "CUST001", 2),
                ("ORD001", "CUST002", 3),
            ],
            ["order_id", "customer_id", "version"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["order_id", "customer_id"],
            order_by=[{"column": "version", "direction": "DESC"}],
            strategy="keep_latest",
        )
        assert result.count() == 2


class TestEdgeCases:
    def test_single_row_group(self, spark):
        df = spark.createDataFrame([("A", 1)], ["id", "val"])
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "val", "direction": "DESC"}],
            strategy="keep_latest",
        )
        assert result.count() == 1
        assert result.collect()[0]["id"] == "A"

    def test_all_duplicates(self, spark):
        df = spark.createDataFrame(
            [("A", 1), ("A", 2), ("A", 3)], ["id", "val"]
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "val", "direction": "DESC"}],
            strategy="keep_latest",
        )
        assert result.count() == 1
        assert result.collect()[0]["val"] == 3

    def test_no_duplicates(self, spark):
        df = spark.createDataFrame(
            [("A", 1), ("B", 2), ("C", 3)], ["id", "val"]
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[{"column": "val", "direction": "DESC"}],
            strategy="keep_latest",
        )
        assert result.count() == 3


class TestInvalidStrategy:
    def test_raises_on_unsupported_strategy(self, spark):
        df = spark.createDataFrame([(1,)], ["id"])
        with pytest.raises(ValueError, match="Unsupported"):
            deduplicate_dataframe(
                df,
                key_columns=["id"],
                order_by=[{"column": "id"}],
                strategy="invalid_strategy",
            )


class TestTieBreaking:
    def test_deterministic_with_multiple_order_columns(self, spark):
        df = spark.createDataFrame(
            [
                ("A", "2024-01-15", 1),
                ("A", "2024-01-15", 2),
            ],
            ["id", "date", "seq"],
        )
        result = deduplicate_dataframe(
            df,
            key_columns=["id"],
            order_by=[
                {"column": "date", "direction": "DESC"},
                {"column": "seq", "direction": "DESC"},
            ],
            strategy="keep_latest",
        )
        assert result.count() == 1
        assert result.collect()[0]["seq"] == 2
