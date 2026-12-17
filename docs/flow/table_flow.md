# Table Flow

_Last updated: 2026-12-17_

> Two diagrams follow: **V1** is the default path, **V2** is used when the `use_materialization_v2`
> behavior flag is enabled. See [flow/README.md](README.md) for what the flag is and how the
> selection works. Source: `dbt/include/databricks/macros/materializations/table.sql`.

For Delta and managed Iceberg, dbt runs `OPTIMIZE` after a write with `liquid_clustered_by`
unless Predictive Optimization maintains the table. With `auto_liquid_cluster` alone, dbt leaves
clustering to Predictive Optimization. Set `skip_optimize: false` to force inline optimization
or `skip_optimize: true` to skip it. The project skip variables take precedence.

## V1 Table Flow

```mermaid
flowchart LR
    PRE[Run pre-hooks] --> EXIST{Existing relation?}
    EXIST -- yes --> DROPNEEDED{"Shallow clone, non-table, or not a replaceable\nDelta/Iceberg table?"}
    EXIST -- no --> CREATE
    DROPNEEDED -- yes --> DROP[Drop existing relation]
    DROPNEEDED -- no --> UNSET["SQL only: unset tags on existing<br/>columns the new query removes"]
    UNSET --> CREATE
    DROP --> CREATE{Language?}
    CREATE -- SQL --> SQL[create table as / create or replace table as]
    CREATE -- Python --> PY[Create table with Python]
    SQL --> GRANTS[Apply grants]
    PY --> GRANTS
    GRANTS --> LANGUAGE{Python?}
    LANGUAGE -- yes --> PROPS[Apply tblproperties]
    LANGUAGE -- no --> TAGS[Apply table tags]
    PROPS --> TAGS
    TAGS --> COLTAGS[Apply column tags]
    COLTAGS --> DOCS[Persist docs]
    DOCS --> CONSTRAINTS[Persist constraints]
    CONSTRAINTS --> OPT[Optimize Delta for ZORDER or liquid clustering<br/>and managed Iceberg for liquid clustering]
    OPT --> POST[Run post-hooks]
```

V1 and V2 both call the shared `run_pre_hooks` / `run_post_hooks` helpers; see [hook transaction
categories](README.md#hook-transaction-categories).

## V2 Table Flow

```mermaid
flowchart LR
    PRE[Run pre-hooks] --> LANGUAGE{Language?}
    LANGUAGE -- SQL --> INTSQL[Create intermediate relation with SQL]
    LANGUAGE -- Python --> INTPY[Create intermediate relation with Python]
    INTSQL --> EXIST{Existing relation?}
    INTPY --> EXIST

    EXIST -- no --> CREATE["create_table_at target:<br/>create schema; constraints; table tags;<br/>column tags; insert intermediate"]
    EXIST -- yes --> SAFEPATH{"use_safer_relation_operations and\nexisting can be renamed?"}
    SAFEPATH -- yes --> SAFE["safe_relation_replace:<br/>create_table_at staging; back up existing;<br/>rename staging; drop backup;<br/>rename staged PK/FK; drop intermediate"]
    SAFEPATH -- no --> DROPNEEDED{"Shallow clone, non-table, or not a replaceable\nDelta/Iceberg table?"}
    DROPNEEDED -- yes --> DROP[Drop existing relation]
    DROPNEEDED -- no --> UNSET["Unset tags on existing columns<br/>absent from the intermediate relation"]
    UNSET --> CREATE
    DROP --> CREATE

    CREATE --> GRANTS[Apply grants]
    SAFE --> GRANTS
    GRANTS --> OPT[Optimize Delta for ZORDER or liquid clustering<br/>and managed Iceberg for liquid clustering]
    OPT --> PYCLEAN{Python model?}
    PYCLEAN -- yes --> CLEAN[Drop intermediate relation]
    PYCLEAN -- no --> POST[Run post-hooks]
    CLEAN --> POST
```

The `create_table_at` helper applies constraints, table tags, and column tags before inserting from
the intermediate relation. Unnamed primary and foreign keys get a deterministic name derived from
the relation's identifier. Because those names are unique per schema, the safe-replacement helper
creates every staging primary and foreign key under a staging-derived name, so the server validates
them before the swap, and renames each to its configured or model-derived name after the old table's
backup is dropped. It also
performs its own intermediate cleanup;
Python paths also clean up the intermediate relation after optimization. Unlike V1, V2 does not call
`persist_docs` — column and relation comments are handled on the create/insert path.

Safe staging renames tables, which Databricks rejects for Hive metastore managed Delta tables on
S3 unless `spark.databricks.delta.alterTable.rename.enabledOnAWS` is set on the cluster.

When a build drops the existing relation or uses safe staging, it calls `cache_replaced_relation`
(see the [replace flow](replace_flow.md)) after creating the table and before post-hooks, so the
model's post-hooks and later lookups in the run see the new table. An ordinary `CREATE OR REPLACE`
rebuild of an existing table does not touch the relation cache.

Row filters and column masks are add-only: dbt applies the ones the model declares and never
removes others. A `CREATE OR REPLACE` rebuild keeps policies the model doesn't declare, because
Databricks retains them. Safe staging and the drop-and-recreate paths build a new table, so those
policies are lost.
