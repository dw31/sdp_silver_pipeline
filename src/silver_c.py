"""Silver C: Deduplication Layer.

SDP materialized view that reads from Silver B and removes duplicate
records based on a composite key with deterministic ordering.
"""

from pyspark import pipelines as dp

from lib.config_loader import load_config, load_schema
from lib.deduplicators import deduplicate_dataframe
from lib.expectations import build_expectation_dicts

config = load_config(spark.conf.get("pipeline.config_path"))
schema = load_schema(spark.conf.get("pipeline.schema_path"))
exp_dicts = build_expectation_dicts(config["silver_c"].get("expectations", []))

silver_c_cfg = config["silver_c"]
silver_b_table = config["silver_b"]["table_name"]
dedup_cfg = silver_c_cfg["deduplication"]

_decorator = (
    dp.materialized_view
    if silver_c_cfg.get("persist", True)
    else dp.temporary_view
)


@_decorator(
    name=silver_c_cfg["table_name"],
    comment=silver_c_cfg.get("description", ""),
    cluster_by=silver_c_cfg.get("cluster_by"),
    table_properties=silver_c_cfg.get("table_properties", {}),
)
@dp.expect_all(exp_dicts["warn"])
@dp.expect_all_or_drop(exp_dicts["drop"])
@dp.expect_all_or_fail(exp_dicts["fail"])
def silver_c():
    silver_b_df = spark.read.table(silver_b_table)
    deduplicated = deduplicate_dataframe(
        silver_b_df,
        dedup_cfg["key_columns"],
        dedup_cfg["order_by"],
        dedup_cfg["strategy"],
    )

    # Apply output column pruning/ordering if defined in schema
    output_columns = schema.get("silver_c", {}).get("output_columns")
    if output_columns:
        deduplicated = deduplicated.select(*output_columns)

    return deduplicated
