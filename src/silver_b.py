"""Silver B: Transformation Layer.

SDP materialized view that reads from Silver A and applies business logic
transformations: derived columns, row filters, metadata columns, column
drops, and column renames. Transformations applied in config order.
"""

from pyspark import pipelines as dp

from lib.config_loader import load_config, load_schema
from lib.transformers import apply_transformations
from lib.expectations import build_expectation_dicts

config = load_config(spark.conf.get("pipeline.config_path"))
schema = load_schema(spark.conf.get("pipeline.schema_path"))
exp_dicts = build_expectation_dicts(config["silver_b"].get("expectations", []))

silver_b_cfg = config["silver_b"]
silver_a_table = config["silver_a"]["table_name"]

_decorator = (
    dp.materialized_view
    if silver_b_cfg.get("persist", True)
    else dp.temporary_view
)


@_decorator(
    name=silver_b_cfg["table_name"],
    comment=silver_b_cfg.get("description", ""),
    cluster_by=silver_b_cfg.get("cluster_by"),
    table_properties=silver_b_cfg.get("table_properties", {}),
)
@dp.expect_all(exp_dicts["warn"])
@dp.expect_all_or_drop(exp_dicts["drop"])
@dp.expect_all_or_fail(exp_dicts["fail"])
def silver_b():
    silver_a_df = spark.read.table(silver_a_table)
    transformed = apply_transformations(
        silver_a_df, silver_b_cfg["transformations"]
    )

    # Apply output column pruning/ordering if defined in schema
    output_columns = schema.get("silver_b", {}).get("output_columns")
    if output_columns:
        transformed = transformed.select(*output_columns)

    return transformed
