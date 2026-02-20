"""Transformation functions for Silver B layer.

Provides pure DataFrame functions for applying sequential transformations
defined in config: derived columns, row filters, metadata columns,
column drops, and column renames. No SDP dependency.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def apply_transformations(df: DataFrame, transformations: list[dict]) -> DataFrame:
    """Sequentially apply transformations from config.

    Dispatches to a handler per transformation type. Transformations are
    applied in the order they appear in the config list.

    Args:
        df: Input DataFrame (typically Silver A output).
        transformations: List of transformation dicts from the YAML config's
            silver_b.transformations section.

    Returns:
        Transformed DataFrame.

    Raises:
        ValueError: If an unsupported transformation type is encountered.
    """
    for t in transformations:
        t_type = t["type"]
        handler = _HANDLERS.get(t_type)
        if handler is None:
            raise ValueError(f"Unsupported transformation type: '{t_type}'")
        df = handler(df, t)
    return df


def _handle_derive_column(df: DataFrame, t: dict) -> DataFrame:
    """Add a new column computed from a Spark SQL expression."""
    return df.withColumn(t["name"], F.expr(t["expression"]))


def _handle_filter(df: DataFrame, t: dict) -> DataFrame:
    """Remove rows not matching the condition."""
    return df.filter(t["condition"])


def _handle_add_metadata(df: DataFrame, t: dict) -> DataFrame:
    """Add pipeline tracking columns (run ID, timestamp, etc.)."""
    for col_def in t["columns"]:
        df = df.withColumn(col_def["name"], F.expr(col_def["expression"]))
    return df


def _handle_drop_column(df: DataFrame, t: dict) -> DataFrame:
    """Remove a column from the DataFrame."""
    return df.drop(t["name"])


def _handle_rename_column(df: DataFrame, t: dict) -> DataFrame:
    """Rename a column in-place."""
    return df.withColumnRenamed(t["old_name"], t["new_name"])


_HANDLERS = {
    "derive_column": _handle_derive_column,
    "filter": _handle_filter,
    "add_metadata": _handle_add_metadata,
    "drop_column": _handle_drop_column,
    "rename_column": _handle_rename_column,
}
