"""Tests for lib/expectations.py."""

import pytest
from pyspark.testing import assertDataFrameEqual

from lib.expectations import build_expectation_dicts, build_quarantine_filter


class TestBuildExpectationDicts:
    def test_groups_by_action(self):
        expectations = [
            {"name": "valid_id", "expression": "id IS NOT NULL", "action": "drop"},
            {"name": "valid_amt", "expression": "amt >= 0", "action": "warn"},
            {"name": "critical", "expression": "x > 0", "action": "fail"},
        ]
        result = build_expectation_dicts(expectations)

        assert result["drop"] == {"valid_id": "id IS NOT NULL"}
        assert result["warn"] == {"valid_amt": "amt >= 0"}
        assert result["fail"] == {"critical": "x > 0"}

    def test_empty_expectations(self):
        result = build_expectation_dicts([])
        assert result == {"warn": {}, "drop": {}, "fail": {}}

    def test_multiple_same_action(self):
        expectations = [
            {"name": "check1", "expression": "a > 0", "action": "warn"},
            {"name": "check2", "expression": "b > 0", "action": "warn"},
            {"name": "check3", "expression": "c > 0", "action": "warn"},
        ]
        result = build_expectation_dicts(expectations)
        assert len(result["warn"]) == 3
        assert result["drop"] == {}
        assert result["fail"] == {}

    def test_mixed_actions(self):
        expectations = [
            {"name": "w1", "expression": "a", "action": "warn"},
            {"name": "d1", "expression": "b", "action": "drop"},
            {"name": "w2", "expression": "c", "action": "warn"},
            {"name": "f1", "expression": "d", "action": "fail"},
            {"name": "d2", "expression": "e", "action": "drop"},
        ]
        result = build_expectation_dicts(expectations)
        assert len(result["warn"]) == 2
        assert len(result["drop"]) == 2
        assert len(result["fail"]) == 1


class TestBuildQuarantineFilter:
    def test_no_expectations_returns_false(self, spark):
        df = spark.createDataFrame([(1,), (2,)], ["id"])
        result = df.filter(build_quarantine_filter({}))
        assert result.count() == 0

    def test_single_drop_expectation(self, spark):
        df = spark.createDataFrame(
            [(1, "good"), (None, "bad")], ["id", "status"]
        )
        drop_exps = {"valid_id": "id IS NOT NULL"}
        quarantined = df.filter(build_quarantine_filter(drop_exps))
        assert quarantined.count() == 1
        assert quarantined.collect()[0]["status"] == "bad"

    def test_multiple_drop_expectations(self, spark):
        df = spark.createDataFrame(
            [
                (1, 10.0, "ok"),
                (None, 10.0, "null_id"),
                (2, -5.0, "neg_amt"),
                (None, -5.0, "both_bad"),
            ],
            ["id", "amount", "label"],
        )
        drop_exps = {
            "valid_id": "id IS NOT NULL",
            "valid_amount": "amount >= 0",
        }
        quarantined = df.filter(build_quarantine_filter(drop_exps))
        labels = {row["label"] for row in quarantined.collect()}
        assert labels == {"null_id", "neg_amt", "both_bad"}

    def test_all_pass_returns_empty(self, spark):
        df = spark.createDataFrame([(1, 10.0), (2, 20.0)], ["id", "amount"])
        drop_exps = {"valid_id": "id IS NOT NULL", "valid_amount": "amount >= 0"}
        quarantined = df.filter(build_quarantine_filter(drop_exps))
        assert quarantined.count() == 0
