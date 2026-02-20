"""Deduplication functions for Silver C layer.

Provides pure DataFrame functions for window-based deduplication using
composite keys and configurable ordering strategies. No SDP dependency.
"""

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F


def deduplicate_dataframe(
    df: DataFrame,
    key_columns: list[str],
    order_by: list[dict],
    strategy: str = "keep_latest",
) -> DataFrame:
    """Remove duplicates using window-based row_number ranking.

    Partitions the DataFrame by key_columns, orders within each partition
    according to the strategy and order_by specification, assigns a
    row_number, and filters to keep only the first-ranked row per partition.

    Args:
        df: Input DataFrame (typically Silver B output).
        key_columns: Columns that define uniqueness (composite key).
        order_by: List of ordering entries, each with 'column' and
            optional 'direction' ('ASC' or 'DESC').
        strategy: Deduplication strategy. One of:
            - 'keep_latest': DESC ordering (highest value wins)
            - 'keep_earliest': ASC ordering (lowest value wins)
            - 'keep_max': Same as keep_latest
            - 'keep_min': Same as keep_earliest

    Returns:
        Deduplicated DataFrame with one row per unique key combination.

    Raises:
        ValueError: If an unsupported strategy is provided.
    """
    order_cols = _build_order_columns(order_by, strategy)
    window_spec = Window.partitionBy(*key_columns).orderBy(*order_cols)

    ranked = df.withColumn("_row_number", F.row_number().over(window_spec))
    deduplicated = ranked.filter(F.col("_row_number") == 1).drop("_row_number")

    return deduplicated


def _build_order_columns(order_by: list[dict], strategy: str) -> list:
    """Build PySpark ordering column expressions based on strategy.

    The strategy determines the default sort direction:
    - keep_latest / keep_max: DESC
    - keep_earliest / keep_min: ASC

    Explicit 'direction' in order_by entries overrides the strategy default.

    Args:
        order_by: List of ordering entries.
        strategy: Deduplication strategy name.

    Returns:
        List of PySpark Column expressions with ordering applied.

    Raises:
        ValueError: If the strategy is not recognized.
    """
    strategy_defaults = {
        "keep_latest": "DESC",
        "keep_earliest": "ASC",
        "keep_max": "DESC",
        "keep_min": "ASC",
    }

    if strategy not in strategy_defaults:
        raise ValueError(
            f"Unsupported deduplication strategy: '{strategy}'. "
            f"Must be one of: {sorted(strategy_defaults.keys())}"
        )

    default_direction = strategy_defaults[strategy]
    order_cols = []

    for entry in order_by:
        col = F.col(entry["column"])
        direction = entry.get("direction", default_direction)
        if direction.upper() == "DESC":
            order_cols.append(col.desc())
        else:
            order_cols.append(col.asc())

    return order_cols
