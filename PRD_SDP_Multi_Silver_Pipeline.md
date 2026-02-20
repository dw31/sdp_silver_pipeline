# Product Requirements Document: Config-Driven SDP Multi-Silver Data Pipeline

| Field | Value |
|---|---|
| **Document Title** | Product Requirements Document: Config-Driven SDP Multi-Silver Data Pipeline |
| **Version** | 2.0 |
| **Author** | Doug |
| **Date** | February 20, 2026 |
| **Status** | Draft |
| **Platform** | Azure Databricks (Runtime 18.0+, Spark 4.1) |
| **Framework** | Spark Declarative Pipelines (SDP) / Lakeflow SDP |

### Change Log

| Version | Date | Description |
|---|---|---|
| 1.0 | 2026-02-20 | Initial draft |
| 2.0 | 2026-02-20 | Added config-driven data quality expectations (Section 9.1), Liquid Clustering (Sections 4 & 5), table properties (Section 4), comment mapping (Section 5), event log monitoring queries (Section 9.2), SQL alerts (Section 9.3), quarantine pattern (Section 5.1), temporary view option (Section 3.2), refresh policy (Section 4), PySpark testing utilities (Section 7), predictive optimization (Section 9.4), DAB reference structure (Section 8.4), Spark configuration (Section 4), priority appendix (Appendix D) |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Goals and Non-Goals](#2-goals-and-non-goals)
3. [Technical Architecture](#3-technical-architecture)
4. [Configuration Specification](#4-configuration-specification)
5. [Silver Layer Specifications](#5-silver-layer-specifications)
6. [Standard Library Design](#6-standard-library-design)
7. [Testing Strategy](#7-testing-strategy)
8. [Deployment and CI/CD](#8-deployment-and-cicd)
9. [Data Quality and Observability](#9-data-quality-and-observability)
10. [Acceptance Criteria](#10-acceptance-criteria)
- [Appendix A: Example YAML Pipeline Config](#appendix-a-example-yaml-pipeline-config)
- [Appendix B: Example JSON Schema File](#appendix-b-example-json-schema-file)
- [Appendix C: Glossary](#appendix-c-glossary)
- [Appendix D: v2 Change Priority and Citations](#appendix-d-v2-change-priority-and-citations)

---

## 1. Executive Summary

This document defines the product requirements for a **config-driven, multi-layer Silver data pipeline** built on **Spark Declarative Pipelines (SDP)** in Apache Spark 4.1, running on Azure Databricks with Runtime 18.0+. The pipeline reads from a Bronze table and progressively refines data through three Silver layers, each implemented as an SDP materialized view registered in Unity Catalog.

The core design principle is **separation of configuration from execution logic**. All schema definitions are externalized into a JSON schema file, while transformation rules, deduplication strategies, data quality expectations, and pipeline settings are maintained in a YAML configuration file. The pipeline code reads both files at runtime and applies plug-and-play DataFrame functions from a shared standard library. This architecture enables teams to onboard new data sources by authoring config and schema files alone, with no pipeline code changes required.

### 1.1 Pipeline Flow Summary

```
┌───────────────┐     ┌───────────────┐     ┌───────────────┐     ┌───────────────┐
│   BRONZE      │ ───> │   SILVER A    │ ───> │   SILVER B    │ ───> │   SILVER C    │
│  (Raw Data)    │     │  (Standardize)│     │ (Transform)   │     │  (Deduplicate)│
└───────────────┘     │  + Quarantine  │     └───────────────┘     └───────────────┘
                      └───────────────┘
```

| Layer | Purpose | SDP Type | Config Section |
|---|---|---|---|
| **Bronze** | Raw ingested data (source of truth) | Existing table | `pipeline.bronze_table` |
| **Silver A** | Column rename, type cast, format standardization, quarantine routing | Materialized View | `silver_a` |
| **Silver B** | Business logic transformations and derived columns | Materialized View | `silver_b` |
| **Silver C** | Deterministic deduplication | Materialized View | `silver_c` |

---

## 2. Goals and Non-Goals

### 2.1 Goals

1. **Config-driven pipeline definition:** Silver layer column schemas are defined in a JSON schema file; transformation rules, deduplication strategies, data quality expectations, and pipeline settings are defined in a YAML config file. No processing logic is hardcoded in pipeline source.
2. **Plug-and-play library functions:** Each Silver layer delegates its core logic to composable DataFrame functions in a shared, tested standard library. Functions support `DataFrame.transform()` chaining for clean composition.
3. **Declarative execution via SDP:** Leverage Spark 4.1 Declarative Pipelines for automatic dependency resolution, parallel execution, dry-run validation, and checkpoint management.
4. **Unity Catalog integration:** All output tables are registered as Unity Catalog managed tables with full lineage, access control, and discoverability.
5. **Declarative data quality:** Each Silver layer enforces config-driven SDP expectations (`@dp.expect`, `@dp.expect_or_drop`, `@dp.expect_or_fail`) with pass/fail metrics tracked in the SDP event log.
6. **Testability:** Every library function is independently unit-testable with pytest using `assertDataFrameEqual` and `assertSchemaEqual`, with integration tests validating end-to-end pipeline correctness.
7. **Repeatability and idempotency:** Pipeline re-runs produce identical results. Materialized views inherently support full recomputation.
8. **Performance optimisation:** Silver tables use Liquid Clustering for automatic data layout optimisation, with Predictive Optimisation enabled at the schema level for automatic OPTIMIZE, VACUUM, and ANALYZE.

### 2.2 Non-Goals

- Real-time streaming ingestion into Bronze (Bronze table is assumed to already exist).
- CDC or SCD Type 2 processing (the pipeline processes batch snapshots, not change feeds).
- Cross-pipeline orchestration or scheduling (handled externally by Lakeflow Jobs or Databricks Workflows).
- Gold layer aggregation or reporting views (out of scope for this PRD).
- Multi-tenant isolation within a single pipeline instance.

---

## 3. Technical Architecture

### 3.1 Platform and Runtime

| Component | Specification |
|---|---|
| **Cloud Platform** | Microsoft Azure |
| **Compute** | Azure Databricks (Premium tier) |
| **Runtime** | Databricks Runtime 18.0+ (Spark 4.1) |
| **Pipeline Framework** | Spark Declarative Pipelines (SDP) / Lakeflow SDP |
| **Data Format** | Delta Lake (managed tables) |
| **Catalog** | Unity Catalog |
| **Language** | Python (PySpark) |
| **Pipeline Config** | YAML (pipeline settings) + JSON (schemas) |
| **CI/CD** | Databricks Asset Bundles (DAB), GitHub Actions, Azure DevOps, or equivalent |

### 3.2 SDP Pipeline Structure

The pipeline is implemented as an SDP pipeline project consisting of Python source files and a `spark-pipeline.yml` specification file. SDP analyzes the dependency graph across all Silver layers and orchestrates execution automatically, including parallelization of independent flows and transient failure retry.

Each Silver layer is defined as an **SDP materialized view** using the `@dp.materialized_view` decorator from `pyspark.pipelines`. Materialized views are batch flows that SDP fully recomputes on each pipeline update, making them ideal for transformation layers that need deterministic, reproducible results.

#### 3.2.1 SDP Dataset Types

The pipeline uses materialized views for all Silver layers. For reference, the full SDP dataset type matrix:

| Decorator | Behaviour | Use Case |
|---|---|---|
| `@dp.table` | Streaming table. Ingests incrementally via `readStream`. Append-only by default. | Bronze ingestion (Auto Loader, Kafka) |
| `@dp.materialized_view` | Batch table. Recomputed on each refresh via `spark.read`. Supports full SQL/DF API. | Silver enrichment, Gold aggregation |
| `@dp.temporary_view` | Intermediate result within the pipeline. Not persisted to storage. | Shared CTEs, intermediate joins |
| `@dp.append_flow` | Additional source for a streaming table. Multiple flows can write to one target. | Multi-source ingestion, one-time backfills |

**When to use `@dp.temporary_view`:** If a Silver layer is only consumed by the next Silver layer and is never queried directly by downstream consumers, it may be declared as a temporary view to save storage and reduce refresh time. This is configurable per layer via the `persist` field in the YAML config (see Section 4.1.3).

#### 3.2.2 Pipeline Spec File

The `spark-pipeline.yml` configures the SDP pipeline project:

```yaml
name: customer_orders_pipeline
libraries:
  - glob:
      include: src/**
catalog: main
database: sales
configuration:
  spark.sql.shuffle.partitions: "200"
  pipeline.config_path: "/Workspace/configs/customer_orders.yml"
  pipeline.schema_path: "/Workspace/configs/customer_orders_schema.json"
```

#### 3.2.3 Pipeline Source Code Layout

```
project/
  spark-pipeline.yml
  src/
    silver_a.py          # @dp.materialized_view for standardization
    silver_b.py          # @dp.materialized_view for transformations
    silver_c.py          # @dp.materialized_view for deduplication
  lib/
    standardizers.py     # Plug-and-play format/rename functions
    transformers.py      # Plug-and-play transformation functions
    deduplicators.py     # Plug-and-play deduplication functions
    expectations.py      # Config-driven expectation dict builder
    config_loader.py     # YAML + JSON config parser and validator
  tests/
    test_standardizers.py
    test_transformers.py
    test_deduplicators.py
    test_expectations.py
    test_config_loader.py
    test_integration.py
  configs/
    customer_orders.yml           # Pipeline settings config
    customer_orders_schema.json   # Column schema definitions
```

---

## 4. Configuration Specification

The pipeline configuration is split across two files: a YAML pipeline config that defines the Bronze source, Unity Catalog target coordinates, transformation rules, data quality expectations, and deduplication strategies; and a JSON schema file that defines the column-level schemas for each Silver layer. This separation allows schema definitions to be managed independently from pipeline behavior, enabling schema versioning, reuse across pipelines, and tooling integration (e.g., schema registries, code generators). Both files are validated at pipeline startup; any violations cause the pipeline to fail fast with descriptive error messages.

### 4.1 YAML Pipeline Configuration Schema

#### 4.1.1 Top-Level Pipeline Section

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | string | Yes | Pipeline identifier; used in logging and lineage |
| `catalog` | string | Yes | Unity Catalog catalog name |
| `schema` | string | Yes | Unity Catalog schema (database) name |
| `bronze_table` | string | Yes | Fully qualified or unqualified name of the source Bronze table |
| `schema_file` | string | Yes | Relative or absolute path to the JSON schema file defining column schemas for each Silver layer |
| `spark_conf` | map | No | Spark configuration overrides applied to all pipeline queries (see Section 4.1.2) |

#### 4.1.2 Spark Configuration Overrides

The optional `spark_conf` section allows tuning Spark behaviour for the pipeline. These values are written into the `configuration` block of the `spark-pipeline.yml` at deployment time.

| Field | Type | Required | Description |
|---|---|---|---|
| `spark.sql.shuffle.partitions` | string | No | Number of shuffle partitions. Use `"auto"` for AQE-managed sizing, or an explicit integer for small datasets. Default: `"200"` |
| `spark.sql.adaptive.enabled` | string | No | Enable Adaptive Query Execution. Default: `"true"` |
| `spark.sql.adaptive.coalescePartitions.enabled` | string | No | Enable AQE partition coalescing. Default: `"true"` |
| `spark.sql.adaptive.skewJoin.enabled` | string | No | Enable AQE skew join handling. Default: `"true"` |

#### 4.1.3 Silver Layer Common Fields (YAML)

Every Silver layer section (`silver_a`, `silver_b`, `silver_c`) supports the following common fields. Layer-specific fields (transformations, deduplication, quarantine) are defined in their respective sections.

| Field | Type | Required | Description |
|---|---|---|---|
| `table_name` | string | Yes | Target materialized view name in Unity Catalog |
| `description` | string | No | Human-readable description; mapped to the SDP `comment` parameter on the `@dp.materialized_view` decorator |
| `cluster_by` | list[str] | No | Columns for Liquid Clustering. Max 4. Enables automatic data layout optimisation; replaces static `PARTITIONED BY` and `ZORDER BY` |
| `table_properties` | map | No | Delta table properties set on the materialized view (e.g., quality tier, deletion vectors, change data feed) |
| `persist` | bool | No | If `true` (default), creates a `@dp.materialized_view`. If `false`, creates a `@dp.temporary_view` that is not persisted to storage |
| `refresh_policy` | string | No | Refresh mode: `full` (default) recomputes the entire table on each update; `incremental` processes only new/changed data (requires compatible transformations with no full-partition window functions) |
| `expectations` | list[obj] | No | Data quality expectations enforced by SDP at write time (see Section 4.4) |

#### 4.1.4 Liquid Clustering Guidelines

Liquid Clustering replaces static Hive-style partitioning and Z-ORDER. The framework handles OPTIMIZE automatically; no manual maintenance is required.

| Guideline | Recommendation |
|---|---|
| **Number of keys** | Maximum 4 columns |
| **Column selection** | Frequently filtered columns in downstream queries |
| **Correlated columns** | Include only one of a set of correlated columns |
| **Supported types** | Date, Timestamp, String, Integer, Float, Double, Decimal |
| **Key changes** | No table rewrite needed when changing clustering keys |
| **Streaming tables** | Supported in DBR 15.4+ |

Example:

```yaml
silver_c:
  cluster_by: ["customer_id", "order_date"]
```

This maps to:

```python
@dp.materialized_view(
    name="deduplicated_customer_orders",
    cluster_by=["customer_id", "order_date"],
)
```

#### 4.1.5 Table Properties Reference

The `table_properties` map sets Delta Lake table properties on the materialized view. Common properties:

| Property | Value | Description |
|---|---|---|
| `quality` | `"silver"` | Custom metadata tag indicating the data quality tier |
| `delta.enableDeletionVectors` | `"true"` | Enable deletion vectors for faster UPDATE/DELETE/MERGE. Reduces write amplification by recording deletes as bitmaps rather than rewriting Parquet files |
| `delta.enableChangeDataFeed` | `"true"` | Enable Change Data Feed (CDF) so downstream consumers can read incremental changes via `table_changes()` |

Example:

```yaml
silver_c:
  table_properties:
    quality: "silver"
    delta.enableDeletionVectors: "true"
    delta.enableChangeDataFeed: "true"
```

### 4.2 JSON Schema File

The JSON schema file defines column-level schemas for each Silver layer. It is referenced by the `schema_file` field in the YAML pipeline config. Using JSON provides strict typing, wide tooling support (IDE autocompletion, JSON Schema validation), and clean representation of nested structures like format mappings.

#### 4.2.1 Silver A Column Schema Entries (JSON)

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | string | Yes | Target column name in Silver A output |
| `source_column` | string | Yes | Column name in the Bronze source table |
| `data_type` | string | Yes | Spark SQL data type (STRING, DATE, DECIMAL(10,2), TIMESTAMP, etc.) |
| `format` | string\|object | No | For dates/timestamps: strptime pattern. For coded values: map object with type and mapping fields |

#### 4.2.2 Silver B and C Output Column Lists (JSON)

The JSON schema file can optionally define output_columns for Silver B and Silver C layers to enforce column ordering and pruning in the final output. If omitted, all columns from the upstream layer are carried forward.

### 4.3 YAML Transformation and Deduplication Entries

#### 4.3.1 Silver B Transformation Entries (YAML)

| Field | Type | Required | Description |
|---|---|---|---|
| `type` | string | Yes | Transformation type: derive_column, filter, add_metadata, drop_column, rename_column |
| `name` | string | Cond. | Output column name (required for derive_column, add_metadata) |
| `expression` | string | Cond. | Spark SQL expression to evaluate (required for derive_column) |
| `condition` | string | Cond. | Filter predicate in Spark SQL (required for filter type) |
| `columns` | list | Cond. | List of column definitions for add_metadata type |

#### 4.3.2 Silver C Deduplication Entries (YAML)

| Field | Type | Required | Description |
|---|---|---|---|
| `key_columns` | list[str] | Yes | Columns that define uniqueness (composite key) |
| `order_by` | list[obj] | Yes | Deterministic ordering: each entry has column (str) and direction (ASC\|DESC) |
| `strategy` | string | Yes | Dedup strategy: keep_latest, keep_earliest, keep_max, keep_min |

### 4.4 Data Quality Expectations (YAML)

Each Silver layer can define a list of data quality expectations that SDP enforces at write time. Expectations are declared in the YAML config and translated to the appropriate `@dp.expect*` decorator at runtime.

#### 4.4.1 Expectation Entry Schema

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | string | Yes | Unique expectation identifier; appears in the SDP event log |
| `expression` | string | Yes | Spark SQL boolean expression that each row must satisfy |
| `action` | string | Yes | Enforcement action: `warn`, `drop`, or `fail` |

#### 4.4.2 Action-to-Decorator Mapping

| Action | SDP Decorator | Behaviour |
|---|---|---|
| `warn` | `@dp.expect_all()` | Log the violation to the event log; **keep** the row in the output |
| `drop` | `@dp.expect_all_or_drop()` | **Remove** the row silently from the output |
| `fail` | `@dp.expect_all_or_fail()` | **Halt** the entire pipeline update |

The library module `expectations.py` groups expectations by action and builds the corresponding dicts:

```python
# lib/expectations.py

def build_expectation_dicts(expectations: list[dict]) -> dict:
    """Group config expectations by action into SDP-compatible dicts.

    Returns:
        {
            "warn":  {"name": "expression", ...},
            "drop":  {"name": "expression", ...},
            "fail":  {"name": "expression", ...},
        }
    """
    result = {"warn": {}, "drop": {}, "fail": {}}
    for exp in expectations:
        result[exp["action"]][exp["name"]] = exp["expression"]
    return result
```

#### 4.4.3 Layer-Specific Expectation Guidance

| Layer | Recommended Actions | Rationale |
|---|---|---|
| **Silver A** | `drop` for structurally invalid data, `warn` for unexpected nulls | Standardization should discard records that cannot be typed correctly, but track borderline cases |
| **Silver B** | `warn` for business rule violations, `fail` for critical invariants | Business logic issues should be visible in the event log; pipeline-breaking invariants halt early |
| **Silver C** | `warn` for post-dedup sanity checks | Deduplication is deterministic; expectations here confirm correctness rather than enforce constraints |

Example config:

```yaml
silver_a:
  expectations:
    - name: "valid_order_id"
      expression: "order_id IS NOT NULL"
      action: "drop"
    - name: "valid_amount"
      expression: "order_amount IS NOT NULL AND order_amount >= 0"
      action: "drop"
    - name: "valid_status"
      expression: "order_status IN ('Active', 'Cancelled', 'Pending')"
      action: "warn"
```

### 4.5 Example Configuration Files

*See Appendix A for the full annotated YAML configuration and Appendix B for the full JSON schema file.*

---

## 5. Silver Layer Specifications

### 5.1 Silver A: Standardization Layer

#### 5.1.1 Purpose

Silver A reads from the Bronze table and produces a clean, consistently named and typed materialized view. This layer is responsible for column renaming, data type casting, date/timestamp format parsing, coded value mapping, and quarantine routing for structurally invalid records. No business logic or filtering is applied at this layer.

#### 5.1.2 Processing Rules

1. **Column Renaming:** Each column defined in the JSON schema's `silver_a` array is selected from the Bronze table using `source_column` and aliased to `name`.
2. **Type Casting:** The `data_type` field specifies the target Spark SQL type. The standardizer casts each column using a safe cast with null-on-failure semantics.
3. **Format Parsing:** Date and timestamp columns with a `format` string are parsed using `to_date()` or `to_timestamp()` with the specified pattern before casting.
4. **Value Mapping:** Columns with a map-type `format` apply a lookup dictionary using a `when`/`otherwise` chain or a map column to translate coded values to human-readable labels.
5. **Column Pruning:** Only columns defined in the JSON schema are included in the output. Unlisted Bronze columns are dropped.
6. **Data Quality Enforcement:** Expectations defined in the `expectations` config are applied via SDP decorators. Rows failing `drop`-action expectations are removed from the output.

#### 5.1.3 Quarantine Pattern

When enabled via config, Silver A routes records that fail quality expectations to a separate quarantine table rather than silently dropping them. This preserves bad records for investigation and reprocessing.

**Config:**

```yaml
silver_a:
  quarantine:
    enabled: true
    table_name: "quarantine_customer_orders"
```

**Implementation approach:**

1. Add an `is_quarantined` boolean column based on the inverse of all `drop`-action expectation expressions.
2. The main Silver A view filters to `is_quarantined = false`.
3. A companion quarantine view filters to `is_quarantined = true` and is persisted to the configured quarantine table.

```python
# src/silver_a.py (with quarantine)
from pyspark import pipelines as dp
from lib.config_loader import load_config, load_schema
from lib.standardizers import standardize_dataframe
from lib.expectations import build_expectation_dicts

config = load_config(spark.conf.get('pipeline.config_path'))
schema = load_schema(spark.conf.get('pipeline.schema_path'))
exp_dicts = build_expectation_dicts(config['silver_a'].get('expectations', []))

@dp.materialized_view(
    name=config['silver_a']['table_name'],
    comment=config['silver_a'].get('description', ''),
    cluster_by=config['silver_a'].get('cluster_by'),
    table_properties=config['silver_a'].get('table_properties', {}),
)
@dp.expect_all(exp_dicts['warn'])
@dp.expect_all_or_drop(exp_dicts['drop'])
@dp.expect_all_or_fail(exp_dicts['fail'])
def silver_a():
    bronze_df = spark.table(
        f"{config['pipeline']['catalog']}.{config['pipeline']['schema']}"
        f".{config['pipeline']['bronze_table']}"
    )
    return standardize_dataframe(bronze_df, schema['silver_a'])
```

When quarantine is enabled, a separate companion view is registered:

```python
@dp.materialized_view(
    name=config['silver_a']['quarantine']['table_name'],
    comment="Quarantine table for records failing Silver A quality expectations.",
    table_properties={"quality": "quarantine"},
)
def silver_a_quarantine():
    bronze_df = spark.table(
        f"{config['pipeline']['catalog']}.{config['pipeline']['schema']}"
        f".{config['pipeline']['bronze_table']}"
    )
    standardized = standardize_dataframe(bronze_df, schema['silver_a'])
    quarantine_expr = build_quarantine_filter(exp_dicts['drop'])
    return standardized.filter(quarantine_expr)
```

#### 5.1.4 Library Function

```python
# lib/standardizers.py

def standardize_dataframe(df: DataFrame, schema_config: list[dict]) -> DataFrame:
    """Apply column rename, type cast, and format standardization."""
    # Iterates schema_config entries
    # Applies rename, cast, format parsing, and value mapping
    # Returns DataFrame with only configured columns
```

### 5.2 Silver B: Transformation Layer

#### 5.2.1 Purpose

Silver B reads from Silver A and applies business logic transformations defined in config. This includes derived columns (computed via Spark SQL expressions), row filters, metadata columns, column drops, and column renames. Transformations are applied sequentially in the order they appear in the config.

#### 5.2.2 Supported Transformation Types

| Type | Behavior | Example Expression |
|---|---|---|
| `derive_column` | Adds a new column computed from a Spark SQL expression | `year(order_date)` |
| `filter` | Removes rows not matching the condition | `order_status != 'Cancelled'` |
| `add_metadata` | Adds pipeline tracking columns (run ID, timestamp, etc.) | `current_timestamp()` |
| `drop_column` | Removes a column from the DataFrame | N/A (column name only) |
| `rename_column` | Renames a column in-place | N/A (old_name, new_name) |

#### 5.2.3 SDP Materialized View

```python
# src/silver_b.py
from pyspark import pipelines as dp
from lib.config_loader import load_config
from lib.transformers import apply_transformations
from lib.expectations import build_expectation_dicts

config = load_config(spark.conf.get('pipeline.config_path'))
exp_dicts = build_expectation_dicts(config['silver_b'].get('expectations', []))

@dp.materialized_view(
    name=config['silver_b']['table_name'],
    comment=config['silver_b'].get('description', ''),
    cluster_by=config['silver_b'].get('cluster_by'),
    table_properties=config['silver_b'].get('table_properties', {}),
)
@dp.expect_all(exp_dicts['warn'])
@dp.expect_all_or_drop(exp_dicts['drop'])
@dp.expect_all_or_fail(exp_dicts['fail'])
def silver_b():
    silver_a_df = spark.read.table(config['silver_a']['table_name'])
    return apply_transformations(silver_a_df, config['silver_b']['transformations'])
```

#### 5.2.4 Library Function

```python
# lib/transformers.py

def apply_transformations(df: DataFrame, transformations: list[dict]) -> DataFrame:
    """Sequentially apply transformations from config."""
    # Dispatches to handler per transformation type
    # derive_column -> df.withColumn(name, expr(expression))
    # filter -> df.filter(condition)
    # add_metadata -> df.withColumn(name, expr(expression)) for each
    # Returns transformed DataFrame
```

### 5.3 Silver C: Deduplication Layer

#### 5.3.1 Purpose

Silver C reads from Silver B and removes duplicate records based on a composite key, retaining the deterministically ordered winner. This layer ensures downstream consumers receive a clean, unique dataset suitable for analytics and AI workloads.

#### 5.3.2 Deduplication Strategies

| Strategy | Behavior |
|---|---|
| `keep_latest` | Retains the row with the highest value in the order_by column(s) (DESC). Typical for event-sourced data where the latest record is authoritative. |
| `keep_earliest` | Retains the row with the lowest value in the order_by column(s) (ASC). Useful for preserving original creation records. |
| `keep_max` | Retains the row with the maximum value of a specified metric column. Used for dimension tables where the largest value wins. |
| `keep_min` | Retains the row with the minimum value of a specified metric column. Inverse of keep_max. |

#### 5.3.3 SDP Materialized View

```python
# src/silver_c.py
from pyspark import pipelines as dp
from lib.config_loader import load_config
from lib.deduplicators import deduplicate_dataframe
from lib.expectations import build_expectation_dicts

config = load_config(spark.conf.get('pipeline.config_path'))
exp_dicts = build_expectation_dicts(config['silver_c'].get('expectations', []))

@dp.materialized_view(
    name=config['silver_c']['table_name'],
    comment=config['silver_c'].get('description', ''),
    cluster_by=config['silver_c'].get('cluster_by'),
    table_properties=config['silver_c'].get('table_properties', {}),
)
@dp.expect_all(exp_dicts['warn'])
@dp.expect_all_or_drop(exp_dicts['drop'])
@dp.expect_all_or_fail(exp_dicts['fail'])
def silver_c():
    silver_b_df = spark.read.table(config['silver_b']['table_name'])
    return deduplicate_dataframe(
        silver_b_df,
        config['silver_c']['deduplication']['key_columns'],
        config['silver_c']['deduplication']['order_by'],
        config['silver_c']['deduplication']['strategy'],
    )
```

#### 5.3.4 Library Function

```python
# lib/deduplicators.py

def deduplicate_dataframe(
    df: DataFrame,
    key_columns: list[str],
    order_by: list[dict],
    strategy: str = 'keep_latest'
) -> DataFrame:
    """Remove duplicates using window-based row_number ranking."""
    # Builds Window.partitionBy(key_columns).orderBy(...)
    # Applies row_number() and filters to rank == 1
    # Returns deduplicated DataFrame
```

---

## 6. Standard Library Design

### 6.1 Design Principles

1. **Pure DataFrame functions:** Every library function accepts a Spark DataFrame and config parameters, returning a new DataFrame. No side effects, no I/O, no global state.
2. **Composability:** Functions are independently usable and can be composed via `DataFrame.transform()` chaining. A Silver layer's SDP view chains the appropriate function:

    ```python
    result = (bronze_df
        .transform(standardize_dataframe, schema_config)
        .transform(apply_transformations, transforms_config)
        .transform(deduplicate_dataframe, dedup_config))
    ```

3. **Config-driven dispatch:** Library functions iterate config entries and dispatch to typed handlers (e.g., derive_column handler, filter handler). New transformation types can be added by registering a new handler without modifying existing code.
4. **Fail-fast validation:** Each function validates its config inputs before processing. Missing required fields, unsupported types, or malformed expressions raise clear, actionable exceptions.
5. **No SDP dependency:** Library functions have zero dependency on `pyspark.pipelines`. They operate on plain DataFrames and can be tested, debugged, and reused outside of SDP contexts.

### 6.2 Library Modules

| Module | Primary Function | Responsibilities |
|---|---|---|
| `config_loader.py` | `load_config(path)`, `load_schema(path)` | Parse YAML config and JSON schema, validate both, resolve defaults, return typed dicts |
| `standardizers.py` | `standardize_dataframe()` | Column rename, type cast, format parse, value mapping |
| `transformers.py` | `apply_transformations()` | Derive columns, filter rows, add metadata, drop/rename columns |
| `deduplicators.py` | `deduplicate_dataframe()` | Window-based dedup by composite key with configurable ordering |
| `expectations.py` | `build_expectation_dicts()` | Group config expectations by action into SDP-compatible dicts for `@dp.expect_all*` decorators |

---

## 7. Testing Strategy

### 7.1 Unit Tests

Each library module has a corresponding test file. Unit tests use `pytest` with a shared `SparkSession` fixture. Tests create small in-memory DataFrames, apply library functions, and assert expected schema and row-level results using PySpark's built-in test assertions. Unit tests execute locally without Databricks connectivity.

#### 7.1.1 PySpark Test Utilities

The pipeline requires PySpark 3.5+ / DBR 14.2+ which provides:

- **`assertDataFrameEqual(actual, expected)`**: Compares two DataFrames for row-level equality. Supports `checkRowOrder=False` for unordered comparison and `rtol` for floating-point tolerance.
- **`assertSchemaEqual(actual_schema, expected_schema)`**: Compares schemas structurally. Use `ignoreNullable=False` for strict nullable comparison.

Best practice: validate schema *before* comparing DataFrame contents to produce clearer error messages on failure.

```python
import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from lib.standardizers import standardize_dataframe

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[*]").getOrCreate()

def test_standardize_renames_and_casts(spark):
    input_df = spark.createDataFrame(
        [("ORD001", "99.95", "2024-01-15")],
        ["ord_id", "ord_amt", "ord_dt"],
    )
    schema_config = [
        {"name": "order_id", "source_column": "ord_id", "data_type": "STRING"},
        {"name": "order_amount", "source_column": "ord_amt", "data_type": "DECIMAL(10,2)"},
        {"name": "order_date", "source_column": "ord_dt", "data_type": "DATE", "format": "yyyy-MM-dd"},
    ]
    result = standardize_dataframe(input_df, schema_config)

    expected = spark.createDataFrame(
        [("ORD001", Decimal("99.95"), date(2024, 1, 15))],
        ["order_id", "order_amount", "order_date"],
    )
    assertSchemaEqual(result.schema, expected.schema)
    assertDataFrameEqual(result, expected)
```

#### 7.1.2 Coverage Requirements

| Module | Minimum Test Cases |
|---|---|
| `standardizers.py` | Column rename, STRING/DATE/TIMESTAMP/DECIMAL casting, date format parsing, value map lookup, null handling, missing source column behavior |
| `transformers.py` | Each transformation type (derive_column, filter, add_metadata, drop_column, rename_column), sequential application order, invalid expression handling |
| `deduplicators.py` | Each strategy (keep_latest, keep_earliest, keep_max, keep_min), composite keys, tie-breaking, single-row groups, all-duplicate groups |
| `expectations.py` | Grouping by action, empty expectations list, mixed actions, invalid action values |
| `config_loader.py` | Valid YAML parsing, valid JSON schema parsing, missing required fields in either file, invalid data types, malformed YAML/JSON, default value resolution, schema_file path resolution |

### 7.2 Integration Tests

Integration tests execute the full SDP pipeline against a test catalog/schema in Unity Catalog. They validate that SDP correctly resolves the Silver A → Silver B → Silver C dependency graph, that materialized views are correctly created and populated, that expectations are enforced and logged to the event log, and that the final Silver C output matches expected golden datasets.

### 7.3 Dry-Run Validation

Before any data-touching run, the pipeline supports SDP dry-run validation to verify the dependency graph, catch schema mismatches, and detect analysis errors (e.g., referencing a non-existent column) without consuming compute.

**CLI usage:**

```bash
# Validate via Databricks CLI
databricks pipelines validate --pipeline-id <id>

# Validate via DAB
databricks bundle validate -t <target>
```

**What dry-run validates:**
- Dependency graph resolution (all `spark.read.table()` references resolve)
- Schema compatibility between upstream and downstream views
- Expectation expression parsing (no syntax errors in SQL expressions)
- Config file loading (YAML and JSON parse correctly, all required fields present)

---

## 8. Deployment and CI/CD

### 8.1 Deployment Approach

The pipeline is designed to be **deployment-tool agnostic**. It can be deployed and promoted across environments using any CI/CD toolchain that supports Databricks. The SDP pipeline project (spec file, source code, library, config files, and schema files) is the deployable unit. The following deployment options are supported:

- **Databricks Asset Bundles (DAB):** The recommended option for teams already using the Databricks ecosystem. DAB natively understands pipeline specs, handles parameterized environment promotion (dev → staging → prod), and integrates with Databricks Workflows.
- **GitHub Actions / Azure DevOps / Jenkins:** The pipeline project can be deployed via standard CI/CD tools using the Databricks CLI or REST API. The CI pipeline runs unit tests, executes dry-run validation, and deploys source files and configs to the Databricks Workspace.
- **Manual / Workspace Upload:** For development and prototyping, the pipeline project can be uploaded directly to the Databricks Workspace and run via the Lakeflow Pipelines Editor or the spark-pipelines CLI.

### 8.2 Deployment Pipeline (Reference)

Regardless of the CI/CD tool chosen, the recommended deployment workflow follows these stages:

1. **PR Merge:** Triggers CI pipeline that runs unit tests (pytest) and SDP dry-run validation.
2. **Staging Deploy:** Deploys to staging catalog/schema. Integration tests execute against staging data.
3. **Production Deploy:** After staging validation, promotes to production catalog with manual approval gate.
4. **Pipeline Update:** Lakeflow Jobs, Databricks Workflows, or an external orchestrator triggers SDP pipeline updates on schedule or event.

### 8.3 Environment Configuration

Each environment (dev, staging, prod) is differentiated by the Unity Catalog catalog name in the YAML pipeline config. The pipeline code, library, SDP spec, and JSON schema file are identical across environments. Only the config file's catalog and schema fields change. Environment-specific config files (e.g., `customer_orders_dev.yml`, `customer_orders_prod.yml`) or variable substitution in the CI/CD tool are both valid approaches.

### 8.4 Databricks Asset Bundles Reference Structure

For teams using DAB as the deployment method, the following `databricks.yml` serves as a reference starting point:

```yaml
bundle:
  name: customer-orders-silver-pipeline

include:
  - resources/*.yml

workspace:
  host: https://<workspace>.azuredatabricks.net

targets:
  dev:
    mode: development
    default: true
    workspace:
      root_path: /Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/${bundle.target}

  staging:
    mode: production
    workspace:
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}

  prod:
    mode: production
    workspace:
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    run_as:
      service_principal_name: silver-pipeline-sp
```

**Pipeline resource definition** (`resources/pipelines.yml`):

```yaml
resources:
  pipelines:
    silver_pipeline:
      name: "Silver Pipeline - ${bundle.target}"
      target: "${var.catalog}.${var.schema}"

      libraries:
        - file:
            path: ../src/silver_a.py
        - file:
            path: ../src/silver_b.py
        - file:
            path: ../src/silver_c.py

      clusters:
        - label: default
          autoscale:
            min_workers: 1
            max_workers: 4

      configuration:
        spark.sql.shuffle.partitions: "auto"
        pipeline.config_path: "/Workspace/configs/customer_orders_${bundle.target}.yml"
        pipeline.schema_path: "/Workspace/configs/customer_orders_schema.json"

      continuous: false
      development: ${bundle.target == "dev"}
      channel: PREVIEW
```

**DAB CLI workflow:**

```bash
# 1. Validate configuration
databricks bundle validate -t prod

# 2. Preview deployment changes (dry run)
databricks bundle plan -t prod

# 3. Deploy to staging
databricks bundle deploy -t staging --auto-approve

# 4. Run integration tests in staging
databricks bundle run integration_tests -t staging

# 5. Deploy to production
databricks bundle deploy -t prod --auto-approve
```

---

## 9. Data Quality and Observability

### 9.1 SDP Expectations

SDP expectations are a **required feature** of this pipeline. Each Silver layer defines data quality expectations in the YAML config (see Section 4.4). The pipeline code reads the expectations, groups them by action, and applies the corresponding decorators (`@dp.expect_all`, `@dp.expect_all_or_drop`, `@dp.expect_all_or_fail`) to each materialized view.

#### 9.1.1 Expectation Enforcement Summary

| Decorator | SQL Equivalent | Behaviour | Use When |
|---|---|---|---|
| `@dp.expect("name", "expr")` | `CONSTRAINT name EXPECT (expr)` | Log violation, keep row | Monitoring borderline values |
| `@dp.expect_or_drop("name", "expr")` | `EXPECT (expr) ON VIOLATION DROP ROW` | Remove invalid row | Structurally invalid data |
| `@dp.expect_or_fail("name", "expr")` | `EXPECT (expr) ON VIOLATION FAIL UPDATE` | Halt the pipeline | Critical invariant violation |
| `@dp.expect_all(dict)` | Multiple `CONSTRAINT` clauses | Log all violations, keep rows | Batch warn expectations |
| `@dp.expect_all_or_drop(dict)` | Multiple `EXPECT ... DROP ROW` | Remove rows failing any | Batch drop expectations |
| `@dp.expect_all_or_fail(dict)` | Multiple `EXPECT ... FAIL UPDATE` | Halt on any failure | Batch fail expectations |

#### 9.1.2 Expectation Metrics in the Event Log

SDP automatically records expectation pass/fail counts per flow in the pipeline event log. These metrics are queryable via the `event_log()` table-valued function (see Section 9.2).

### 9.2 Pipeline Monitoring

#### 9.2.1 SDP Event Log

The SDP event log captures update history, flow execution times, data quality metrics, and failure details. The following SQL queries can be used to build monitoring dashboards or feed into alerting systems.

**Expectation Pass/Fail Rates:**

```sql
SELECT
    timestamp,
    details:flow_progress:flow_name AS dataset,
    exp.name AS expectation_name,
    exp.dataset AS expectation_dataset,
    exp.passed_records,
    exp.failed_records
FROM event_log("<pipeline_id>"),
LATERAL VIEW explode(
    from_json(
        details:flow_progress:data_quality:expectations,
        'ARRAY<STRUCT<name:STRING,dataset:STRING,passed_records:INT,failed_records:INT>>'
    )
) AS exp
WHERE event_type = 'flow_progress'
ORDER BY timestamp DESC;
```

**Flow Duration Analysis:**

```sql
SELECT
    details:flow_progress:flow_name AS flow_name,
    AVG(details:flow_progress:metrics:seconds_since_last_flow_update) AS avg_duration_seconds,
    SUM(details:flow_progress:metrics:num_output_rows) AS total_output_rows
FROM event_log("<pipeline_id>")
WHERE event_type = 'flow_progress'
  AND details:flow_progress:status = 'COMPLETED'
GROUP BY details:flow_progress:flow_name;
```

**Error Analysis:**

```sql
SELECT
    timestamp,
    level,
    message,
    error.exceptions AS exceptions
FROM event_log("<pipeline_id>")
WHERE level = 'ERROR'
   OR (event_type = 'flow_progress'
       AND details:flow_progress:status = 'FAILED')
ORDER BY timestamp DESC;
```

**Pipeline Update History:**

```sql
SELECT
    origin.update_id,
    timestamp,
    details:update_progress:status AS status,
    details:update_progress:state AS state
FROM event_log("<pipeline_id>")
WHERE event_type = 'update_progress'
ORDER BY timestamp DESC;
```

**Lineage Information:**

```sql
SELECT
    details:flow_definition:flow_name AS flow_name,
    details:flow_definition:input_datasets AS input_datasets,
    details:flow_definition:output_dataset AS output_dataset
FROM event_log("<pipeline_id>")
WHERE event_type = 'flow_definition';
```

#### 9.2.2 System Tables

Pipeline-level monitoring is also available via the `system.lakeflow` schema:

```sql
-- Pipeline overview
SELECT pipeline_id, name, state, creator_id, run_as_user_name
FROM system.lakeflow.pipelines
WHERE delete_time IS NULL;

-- Pipeline update timeline
SELECT
    pipeline_id,
    update_id,
    state,
    period_start_time,
    period_end_time,
    TIMESTAMPDIFF(MINUTE, period_start_time, period_end_time) AS duration_minutes
FROM system.lakeflow.pipeline_update_timeline
WHERE period_start_time > CURRENT_TIMESTAMP - INTERVAL 7 DAYS
ORDER BY period_start_time DESC;
```

#### 9.2.3 Unity Catalog Lineage

Automatic column-level lineage from Bronze through Silver C is provided by Unity Catalog. No additional configuration is required for managed tables.

#### 9.2.4 Pipeline Metadata Columns

Silver B's `add_metadata` transformation injects `_pipeline_run_id` and `_processed_at` for auditability.

### 9.3 SQL Alerts

SQL alerts complement SDP expectations by providing time-based and aggregate checks that run outside the pipeline on a schedule. Alerts are created in Databricks SQL and can notify via email, Slack, PagerDuty, Microsoft Teams, or webhook.

#### 9.3.1 Recommended Alerts

| Alert Name | Query Logic | Trigger Condition | Severity |
|---|---|---|---|
| **Data Freshness** | `TIMESTAMPDIFF(HOUR, MAX(_processed_at), CURRENT_TIMESTAMP)` from Silver C | `> 2` hours | High |
| **Duplicate Detection** | `SELECT COUNT(*) FROM (SELECT order_id, COUNT(*) ... HAVING COUNT(*) > 1)` from Silver C | `> 0` | Critical |
| **Null Percentage** | `SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*)` from Silver A | `> 5` percent | Medium |
| **Row Count Drop** | `CASE WHEN COUNT(*) < <expected_min> THEN 1 ELSE 0 END` from Silver C | `= 1` | High |
| **Schema Drift** | `SELECT COUNT(column_name) FROM information_schema.columns WHERE table_name = '<silver_c>'` | `!= <expected_columns>` | Medium |

#### 9.3.2 Example Alert Query

```sql
-- Data freshness: alert if Silver C hasn't been updated in 2+ hours
SELECT
    TIMESTAMPDIFF(HOUR, MAX(_processed_at), CURRENT_TIMESTAMP) AS hours_since_update
FROM main.sales.deduplicated_customer_orders;
-- Trigger when: hours_since_update > 2
```

### 9.4 Predictive Optimisation

For Unity Catalog managed tables, Databricks Predictive Optimisation can be enabled at the catalog or schema level to automatically run OPTIMIZE, VACUUM, and ANALYZE based on table usage patterns. This eliminates the need for manual maintenance scheduling.

```sql
-- Enable at the pipeline's target schema level
ALTER SCHEMA sales ENABLE PREDICTIVE OPTIMIZATION;
```

**Operations performed automatically:**

| Operation | Purpose | Trigger |
|---|---|---|
| **OPTIMIZE** | File compaction and incremental clustering | Based on file fragmentation metrics |
| **VACUUM** | Remove unused data files beyond retention period | Based on retention period |
| **ANALYZE** | Update table statistics for query optimisation | Based on data change volume |

**Requirements:** Premium plan or higher, Unity Catalog managed tables only, supported regions.

**Monitoring:**

```sql
SELECT *
FROM system.storage.predictive_optimization_operations_history
WHERE table_name IN (
    'standardized_customer_orders',
    'transformed_customer_orders',
    'deduplicated_customer_orders'
)
ORDER BY timestamp DESC;
```

---

## 10. Acceptance Criteria

1. Pipeline reads from a configurable Bronze table and produces three Silver materialized views in Unity Catalog.
2. All Silver layer schemas are driven by the JSON schema file, and all transformation/deduplication/expectation rules are driven by the YAML config file, with no hardcoded values in pipeline source.
3. Changing either config file and re-running the pipeline produces correctly updated Silver tables without code changes.
4. Each library function (standardize, transform, deduplicate, expectations) is independently testable and passes all unit tests using `assertDataFrameEqual` and `assertSchemaEqual`.
5. SDP dry-run completes without errors for a valid config file.
6. SDP correctly resolves the Silver A → B → C dependency graph and executes layers in order.
7. Silver C output contains zero duplicate records for the configured key columns.
8. All configured expectations are enforced at write time, with pass/fail metrics visible in the SDP event log.
9. Pipeline is deployable across dev, staging, and production environments using any supported CI/CD tool (DAB, GitHub Actions, Azure DevOps, or manual).
10. All materialized views are registered in Unity Catalog with correct catalog, schema, table names, comments, clustering keys, and table properties.
11. Pipeline re-runs are idempotent and produce identical results.
12. When quarantine is enabled, records failing Silver A quality expectations are routed to the quarantine table rather than silently dropped.

---

## Appendix A: Example YAML Pipeline Config

*customer_orders.yml*

```yaml
pipeline:
  name: "customer_orders_pipeline"
  catalog: "main"
  schema: "sales"
  bronze_table: "raw_customer_orders"
  schema_file: "configs/customer_orders_schema.json"
  spark_conf:
    spark.sql.shuffle.partitions: "auto"
    spark.sql.adaptive.enabled: "true"

silver_a:
  table_name: "standardized_customer_orders"
  description: "Column renaming, type casting, and format normalization"
  cluster_by: ["customer_id", "order_date"]
  table_properties:
    quality: "silver"
  persist: true
  refresh_policy: "full"
  expectations:
    - name: "valid_order_id"
      expression: "order_id IS NOT NULL"
      action: "drop"
    - name: "valid_amount"
      expression: "order_amount IS NOT NULL AND order_amount >= 0"
      action: "drop"
    - name: "valid_status"
      expression: "order_status IN ('Active', 'Cancelled', 'Pending')"
      action: "warn"
  quarantine:
    enabled: true
    table_name: "quarantine_customer_orders"

silver_b:
  table_name: "transformed_customer_orders"
  description: "Business logic transformations"
  cluster_by: ["customer_id", "order_date"]
  table_properties:
    quality: "silver"
  persist: true
  refresh_policy: "full"
  expectations:
    - name: "valid_order_year"
      expression: "order_year IS NOT NULL AND order_year >= 2000"
      action: "warn"
    - name: "valid_bucket"
      expression: "amount_bucket IN ('Small', 'Medium', 'Large')"
      action: "warn"
  transformations:
    - type: "derive_column"
      name: "order_year"
      expression: "year(order_date)"
    - type: "derive_column"
      name: "order_quarter"
      expression: "concat('Q', quarter(order_date))"
    - type: "derive_column"
      name: "amount_bucket"
      expression: >
        CASE
          WHEN order_amount < 100 THEN 'Small'
          WHEN order_amount < 1000 THEN 'Medium'
          ELSE 'Large'
        END
    - type: "filter"
      condition: "order_status != 'Cancelled'"
    - type: "add_metadata"
      columns:
        - name: "_pipeline_run_id"
          expression: "uuid()"
        - name: "_processed_at"
          expression: "current_timestamp()"

silver_c:
  table_name: "deduplicated_customer_orders"
  description: "Deduplication with deterministic ordering"
  cluster_by: ["customer_id", "order_date"]
  table_properties:
    quality: "silver"
    delta.enableDeletionVectors: "true"
    delta.enableChangeDataFeed: "true"
  persist: true
  refresh_policy: "full"
  expectations:
    - name: "no_null_keys"
      expression: "order_id IS NOT NULL AND customer_id IS NOT NULL"
      action: "warn"
  deduplication:
    key_columns: ["order_id"]
    order_by:
      - column: "created_timestamp"
        direction: "DESC"
    strategy: "keep_latest"
```

---

## Appendix B: Example JSON Schema File

*customer_orders_schema.json*

```json
{
  "silver_a": [
    {
      "name": "order_id",
      "source_column": "ord_id",
      "data_type": "STRING"
    },
    {
      "name": "customer_id",
      "source_column": "cust_id",
      "data_type": "STRING"
    },
    {
      "name": "order_date",
      "source_column": "ord_dt",
      "data_type": "DATE",
      "format": "yyyy-MM-dd"
    },
    {
      "name": "order_amount",
      "source_column": "ord_amt",
      "data_type": "DECIMAL(10,2)"
    },
    {
      "name": "order_status",
      "source_column": "status_cd",
      "data_type": "STRING",
      "format": {
        "type": "map",
        "mapping": {
          "A": "Active",
          "C": "Cancelled",
          "P": "Pending"
        }
      }
    },
    {
      "name": "created_timestamp",
      "source_column": "_created_ts",
      "data_type": "TIMESTAMP",
      "format": "yyyy-MM-dd'T'HH:mm:ss"
    }
  ],
  "silver_b": {
    "output_columns": [
      "order_id", "customer_id", "order_date", "order_amount",
      "order_status", "created_timestamp", "order_year",
      "order_quarter", "amount_bucket",
      "_pipeline_run_id", "_processed_at"
    ]
  },
  "silver_c": {
    "output_columns": [
      "order_id", "customer_id", "order_date", "order_amount",
      "order_status", "created_timestamp", "order_year",
      "order_quarter", "amount_bucket",
      "_pipeline_run_id", "_processed_at"
    ]
  }
}
```

---

## Appendix C: Glossary

| Term | Definition |
|---|---|
| **SDP** | Spark Declarative Pipelines — a declarative framework in Apache Spark 4.1 for defining data pipelines as dataflow graphs of materialized views and streaming tables. |
| **Materialized View** | A batch-mode SDP dataset that is precomputed into a Delta table. Fully recomputed on each pipeline update unless `refresh_policy='incremental'` is specified. |
| **Streaming Table** | An SDP dataset backed by streaming flows for incremental append processing (not used in this pipeline). |
| **Temporary View** | An SDP intermediate result (`@dp.temporary_view`) that is not persisted to storage. Useful for shared CTEs. |
| **Flow** | The fundamental unit of data processing in SDP that reads from a source and writes to a target. |
| **Expectation** | A declarative data quality constraint (`@dp.expect*`) enforced by SDP at write time, with pass/fail metrics logged to the event log. |
| **Pipeline Spec** | A YAML file (spark-pipeline.yml) that configures an SDP pipeline project's libraries, catalog, schema, and Spark configuration. Distinct from the pipeline YAML config and JSON schema files. |
| **Unity Catalog** | Databricks' unified governance layer for data and AI assets, providing access control, lineage, and discoverability. |
| **DAB** | Databricks Asset Bundles — an optional deployment and CI/CD framework for packaging Databricks projects. One of several supported deployment methods. |
| **Lakeflow SDP** | The Databricks-managed extension of open-source SDP, adding AUTO CDC, enhanced monitoring, and the Lakeflow Pipelines Editor. |
| **Liquid Clustering** | A Delta Lake feature that replaces static partitioning and Z-ORDER. Automatically reorganises data layout for query performance. Configured via `CLUSTER BY` or the `cluster_by` parameter. |
| **Deletion Vectors** | A Delta Lake feature that records row deletions as bitmaps rather than rewriting Parquet files, improving UPDATE/DELETE/MERGE performance. |
| **Change Data Feed (CDF)** | A Delta Lake feature that records row-level changes (insert, update, delete) for downstream incremental consumption via `table_changes()`. |
| **Predictive Optimisation** | A Databricks feature that automatically runs OPTIMIZE, VACUUM, and ANALYZE on Unity Catalog managed tables based on usage patterns. |
| **Quarantine Table** | A companion table that captures records failing data quality expectations, preserving them for investigation and reprocessing instead of silent deletion. |
| **AQE** | Adaptive Query Execution — a Spark feature that dynamically optimises query plans at runtime, including join strategy switching, partition coalescing, and skew handling. |

---

## Appendix D: v2 Change Priority and Citations

This appendix documents the priority, rationale, and source documentation for each change introduced in version 2.0.

### Change Summary

| # | Change | PRD Sections Modified | Priority | Change Type |
|---|---|---|---|---|
| 1 | Config-driven data quality expectations promoted from future enhancement to required feature | 4.4, 5.1.3, 5.2.3, 5.3.3, 9.1, 10 | **High** | Feature promotion |
| 2 | Liquid Clustering (`cluster_by`) added to Silver layer config | 4.1.3, 4.1.4, Appendix A | **High** | New feature |
| 3 | Delta `table_properties` added to Silver layer config | 4.1.3, 4.1.5, Appendix A | **High** | New feature |
| 4 | `description` field mapped to SDP `comment` decorator parameter | 4.1.3, 5.1.3, 5.2.3, 5.3.3 | Medium | Enhancement |
| 5 | Event log monitoring queries added for expectations, flow duration, errors, lineage | 9.2 | **High** | New section |
| 6 | SQL alerts for data freshness, duplicates, nulls, row count, schema drift | 9.3 | Medium | New section |
| 7 | Quarantine pattern for Silver A bad record routing | 5.1.1, 5.1.3, Appendix A | Medium | New feature |
| 8 | `@dp.temporary_view` option via `persist` config field | 3.2.1, 4.1.3 | Low | New feature |
| 9 | `refresh_policy` config field for incremental vs full recompute | 4.1.3, Appendix A, Appendix C | Medium | New feature |
| 10 | `assertDataFrameEqual`, `assertSchemaEqual`, and `DataFrame.transform()` in testing | 7.1, 7.1.1 | Medium | Enhancement |
| 11 | Predictive Optimisation at schema level | 9.4 | Low | New section |
| 12 | DAB reference structure with `databricks.yml` and pipeline resource | 8.4 | Medium | New section |
| 13 | Spark configuration overrides (`spark_conf`) in pipeline config | 4.1.1, 4.1.2, Appendix A | Low | New feature |

### Citations

#### Change 1: Config-Driven Data Quality Expectations

**Source: `db_declarative_pipelines/03_silver_layer.py` (lines 101–115)**
The existing implementation defines expectations as a dict and applies `@dp.expect_all_or_drop(SILVER_QUALITY)` on the Silver materialized view. The v1 PRD labelled this a "Future Enhancement" despite being already implemented.

**Source: `db_declarative_pipelines/02_bronze_layer.py` (lines 119–120)**
Bronze layer uses `@dp.expect_or_drop` and `@dp.expect` with different actions per constraint.

**Source: Section 3 Study Guide — "Data Quality Expectations"**
Documents all six expectation decorators (`expect`, `expect_or_drop`, `expect_or_fail`, `expect_all`, `expect_all_or_drop`, `expect_all_or_fail`) with Python and SQL syntax, including dict-based batch expectations.

**Source: Section 1 Study Guide — "SDP Dataset Types"**
Documents the expectations API as a core SDP feature, not an optional enhancement.

#### Change 2: Liquid Clustering

**Source: `db_declarative_pipelines/03_silver_layer.py` (line 113)**
`cluster_by=["_ticker", "date"]` is used on the Silver materialized view.

**Source: `db_declarative_pipelines/04_gold_layer.py` (line 85)**
`cluster_by=["_ticker", "date"]` is used on the Gold materialized view.

**Source: Section 6 Study Guide — "Liquid Clustering"**
Comprehensive coverage of Liquid Clustering including key guidelines (max 4 columns, supported types), migration from partitioning/Z-ORDER, `CLUSTER BY AUTO`, and performance characteristics.

#### Change 3: Table Properties

**Source: `db_declarative_pipelines/03_silver_layer.py` (line 112)**
`table_properties={"quality": "silver"}` is set on the Silver materialized view.

**Source: `db_declarative_pipelines/02_bronze_layer.py` (lines 114–117)**
Bronze layer sets `table_properties` including quality tier.

**Source: Section 6 Study Guide — "Deletion Vectors" and "Change Data Feed"**
Documents `delta.enableDeletionVectors` and `delta.enableChangeDataFeed` as table properties with performance and downstream consumption benefits.

#### Change 4: Comment Mapping

**Source: `db_declarative_pipelines/03_silver_layer.py` (lines 110–111)**
`comment="Enriched stock metrics computed via window functions..."` is set on the decorator.

**Source: `db_declarative_pipelines/02_bronze_layer.py` (lines 112–113)**
`comment="Raw stock data ingested from CSV landing zone..."` is set on the decorator.

#### Change 5: Event Log Monitoring Queries

**Source: Section 5 Study Guide — "Lakeflow Declarative Pipeline Monitoring"**
Provides complete SQL queries for querying the SDP event log: expectation pass/fail rates via `LATERAL VIEW explode()`, flow duration analysis, error analysis, update history, and lineage information.

**Source: Section 5 Study Guide — "System Tables for Monitoring"**
Documents `system.lakeflow.pipelines` and `system.lakeflow.pipeline_update_timeline` for pipeline-level monitoring.

#### Change 6: SQL Alerts

**Source: Section 5 Study Guide — "SQL Alerts for Data Quality"**
Documents data freshness alerts, duplicate detection, null percentage thresholds, schema drift detection, and row count validation with example SQL queries and trigger conditions. Lists supported alert destinations (email, Slack, PagerDuty, Teams, webhook).

#### Change 7: Quarantine Pattern

**Source: Section 3 Study Guide — "Quarantine Pattern"**
Provides complete Python and SQL implementations of the quarantine pattern using `is_quarantined` flag columns, partitioning, and separate valid/invalid views. Shows integration with SDP expectations.

**Source: Section 3 Study Guide — "Auto Loader Bad Record Handling"**
Documents `rescuedDataColumn`, `badRecordsPath`, and parser modes (PERMISSIVE, DROPMALFORMED, FAILFAST) for handling malformed records at ingestion.

#### Change 8: Temporary View Option

**Source: `db_declarative_pipelines/02_bronze_layer.py` (lines 33–47)**
The SDP dataset type cheat sheet documents `@dp.temporary_view` as an intermediate result not persisted to storage.

**Source: Section 1 Study Guide — "SDP Dataset Types"**
Documents temporary views as useful for shared CTEs and intermediate results within the pipeline.

#### Change 9: Refresh Policy

**Source: `db_declarative_pipelines/03_silver_layer.py` (lines 19–34)**
The EXAM NOTES document `refresh_policy='incremental'` as an option for materialized views, explaining when full recompute is required (window functions spanning full partitions) vs when incremental is safe.

**Source: Section 1 Study Guide — "Materialized Views"**
Documents that materialized views support `refresh_policy='incremental'` for optimised refreshes.

#### Change 10: PySpark Testing Utilities

**Source: Section 1 Study Guide — "Testing and Debugging"**
Documents `assertDataFrameEqual` (DBR 14.2+) with `checkRowOrder` and `rtol` parameters, `assertSchemaEqual` with `ignoreNullable`, and `DataFrame.transform()` for functional chaining of custom transformations.

#### Change 11: Predictive Optimisation

**Source: Section 6 Study Guide — "Predictive Optimization"**
Documents enabling predictive optimisation at catalog/schema level, the operations it performs automatically (OPTIMIZE, VACUUM, ANALYZE), requirements (Premium plan, UC managed tables), and monitoring via `system.storage.predictive_optimization_operations_history`.

#### Change 12: DAB Reference Structure

**Source: Section 9 Study Guide — "Databricks Asset Bundles"**
Provides detailed bundle project structure, `databricks.yml` with multi-target configuration, pipeline resource definitions, CLI commands (`validate`, `plan`, `deploy`, `run`, `destroy`), and GitHub Actions integration examples.

#### Change 13: Spark Configuration Overrides

**Source: `db_declarative_pipelines/spark-pipeline.yaml` (lines 60–67)**
The existing implementation sets `spark.sql.shuffle.partitions: "8"` in the pipeline spec.

**Source: Section 6 Study Guide — "Adaptive Query Execution"**
Documents AQE configuration including `spark.sql.adaptive.enabled`, `spark.sql.shuffle.partitions`, `spark.sql.adaptive.coalescePartitions.enabled`, and `spark.sql.adaptive.skewJoin.enabled` with recommended settings.
