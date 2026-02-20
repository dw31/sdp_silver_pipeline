"""Expectation builder for SDP data quality decorators.

Groups config-driven expectations by action (warn, drop, fail) into
dicts compatible with @dp.expect_all, @dp.expect_all_or_drop, and
@dp.expect_all_or_fail decorators.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F


def build_expectation_dicts(expectations: list[dict]) -> dict[str, dict[str, str]]:
    """Group config expectations by action into SDP-compatible dicts.

    Args:
        expectations: List of expectation entries, each with 'name',
            'expression', and 'action' keys.

    Returns:
        Dict with keys 'warn', 'drop', 'fail', each mapping expectation
        names to their SQL expressions.

    Example:
        >>> exps = [
        ...     {"name": "valid_id", "expression": "id IS NOT NULL", "action": "drop"},
        ...     {"name": "valid_amt", "expression": "amt >= 0", "action": "warn"},
        ... ]
        >>> result = build_expectation_dicts(exps)
        >>> result['drop']
        {'valid_id': 'id IS NOT NULL'}
        >>> result['warn']
        {'valid_amt': 'amt >= 0'}
    """
    result: dict[str, dict[str, str]] = {"warn": {}, "drop": {}, "fail": {}}
    for exp in expectations:
        action = exp["action"]
        result[action][exp["name"]] = exp["expression"]
    return result


def build_quarantine_filter(drop_expectations: dict[str, str]) -> Column:
    """Build a PySpark Column expression that identifies quarantined rows.

    Quarantined rows are those that fail ANY of the drop-action expectations.
    Returns a Column that is True for rows that should be quarantined.

    Args:
        drop_expectations: Dict mapping expectation names to SQL expressions,
            representing the drop-action expectations from build_expectation_dicts.

    Returns:
        PySpark Column expression that is True for rows failing at least one expectation.
    """
    if not drop_expectations:
        return F.lit(False)

    conditions = [~F.expr(expr) for expr in drop_expectations.values()]
    quarantine_filter = conditions[0]
    for condition in conditions[1:]:
        quarantine_filter = quarantine_filter | condition
    return quarantine_filter
