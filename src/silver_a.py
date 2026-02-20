"""Silver A: Standardization Layer.

SDP materialized view that reads from the Bronze table and produces a
clean, consistently named and typed output. Handles column renaming,
type casting, format parsing, value mapping, and quarantine routing.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from lib.config_loader import load_config, load_schema
from lib.standardizers import standardize_dataframe
from lib.expectations import build_expectation_dicts, build_quarantine_filter

config = load_config(spark.conf.get("pipeline.config_path"))
schema = load_schema(spark.conf.get("pipeline.schema_path"))
exp_dicts = build_expectation_dicts(config["silver_a"].get("expectations", []))

silver_a_cfg = config["silver_a"]
pipeline_cfg = config["pipeline"]

_bronze_fqn = (
    f"{pipeline_cfg['catalog']}.{pipeline_cfg['schema']}.{pipeline_cfg['bronze_table']}"
)

# Determine decorator based on persist setting
_decorator = (
    dp.materialized_view
    if silver_a_cfg.get("persist", True)
    else dp.temporary_view
)


@_decorator(
    name=silver_a_cfg["table_name"],
    comment=silver_a_cfg.get("description", ""),
    cluster_by=silver_a_cfg.get("cluster_by"),
    table_properties=silver_a_cfg.get("table_properties", {}),
)
@dp.expect_all(exp_dicts["warn"])
@dp.expect_all_or_drop(exp_dicts["drop"])
@dp.expect_all_or_fail(exp_dicts["fail"])
def silver_a():
    bronze_df = spark.read.table(_bronze_fqn)
    return standardize_dataframe(bronze_df, schema["silver_a"])


# Quarantine companion view: captures records failing drop-action expectations
_quarantine_cfg = silver_a_cfg.get("quarantine", {})
if _quarantine_cfg.get("enabled", False):

    @dp.materialized_view(
        name=_quarantine_cfg["table_name"],
        comment="Quarantine table for records failing Silver A quality expectations.",
        table_properties={"quality": "quarantine"},
    )
    def silver_a_quarantine():
        bronze_df = spark.read.table(_bronze_fqn)
        standardized = standardize_dataframe(bronze_df, schema["silver_a"])
        quarantine_expr = build_quarantine_filter(exp_dicts["drop"])
        return standardized.filter(quarantine_expr)
