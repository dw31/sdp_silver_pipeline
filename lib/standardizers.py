"""Standardization functions for Silver A layer.

Provides pure DataFrame functions for column renaming, type casting,
date/timestamp format parsing, and coded value mapping. No SDP dependency.

Uses try_to_timestamp for safe date/timestamp parsing (null on failure).
Type casting uses standard .cast() which produces null-on-failure when
spark.sql.ansi.enabled is false, or with try_cast on Spark 4.1+.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Column


def standardize_dataframe(df: DataFrame, schema_config: list[dict]) -> DataFrame:
    """Apply column rename, type cast, and format standardization.

    Iterates the schema_config entries and for each:
    1. Selects the source column from the input DataFrame.
    2. Applies format parsing (date/timestamp) or value mapping if specified.
    3. Casts to the target data type (null on failure).
    4. Aliases to the target column name.

    Only columns defined in schema_config are included in the output.
    Unlisted source columns are dropped.

    Args:
        df: Input DataFrame (typically from Bronze table).
        schema_config: List of column definition dicts from the JSON schema's
            silver_a section. Each entry must have 'name', 'source_column',
            and 'data_type'. Optional 'format' for date/timestamp parsing
            or value mapping.

    Returns:
        DataFrame with standardized columns matching schema_config.
    """
    output_columns: list[Column] = []

    for col_def in schema_config:
        col_expr = _build_column_expression(col_def)
        output_columns.append(col_expr)

    return df.select(output_columns)


def _build_column_expression(col_def: dict) -> Column:
    """Build a PySpark Column expression for a single schema entry."""
    source_col = col_def["source_column"]
    target_name = col_def["name"]
    data_type = col_def["data_type"]
    fmt = col_def.get("format")

    col_expr = F.col(source_col)

    if fmt is not None:
        if isinstance(fmt, dict) and fmt.get("type") == "map":
            col_expr = _apply_value_mapping(col_expr, fmt["mapping"])
        elif isinstance(fmt, str):
            col_expr = _apply_format_parsing(col_expr, data_type, fmt)

    col_expr = col_expr.cast(data_type)

    return col_expr.alias(target_name)


def _apply_value_mapping(col_expr: Column, mapping: dict) -> Column:
    """Apply a coded-value-to-label mapping using a when/otherwise chain.

    Args:
        col_expr: Source column expression.
        mapping: Dict mapping source codes to target labels.

    Returns:
        Column expression with mapped values. Unmapped values become null.
    """
    result = None
    for code, label in mapping.items():
        condition = F.when(col_expr == F.lit(code), F.lit(label))
        if result is None:
            result = condition
        else:
            result = result.when(col_expr == F.lit(code), F.lit(label))

    if result is None:
        return col_expr

    return result.otherwise(F.lit(None))


def _apply_format_parsing(col_expr: Column, data_type: str, fmt: str) -> Column:
    """Apply date or timestamp format parsing with safe (try) variants.

    Uses try_to_timestamp for null-on-failure semantics, which avoids
    exceptions for malformed input regardless of ANSI mode settings.

    Args:
        col_expr: Source column expression (expected to be a string).
        data_type: Target Spark SQL data type (e.g., 'DATE', 'TIMESTAMP').
        fmt: strptime-compatible format pattern (e.g., 'yyyy-MM-dd').

    Returns:
        Column expression with parsed date/timestamp (null if unparseable).
    """
    upper_type = data_type.upper()
    if upper_type == "DATE":
        return F.try_to_timestamp(col_expr, F.lit(fmt)).cast("DATE")
    elif upper_type == "TIMESTAMP":
        return F.try_to_timestamp(col_expr, F.lit(fmt))
    return col_expr
