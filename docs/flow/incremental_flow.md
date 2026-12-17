# Incremental Flow

_Last updated: 2026-12-17_

> Two diagrams follow: **Existing** is the default path, **New** is used when the
> `use_materialization_v2` behavior flag is enabled. See [flow/README.md](README.md) for what the
> flag is and how the selection works. Source:
> `dbt/include/databricks/macros/materializations/incremental/incremental.sql`.

For Delta and managed Iceberg, dbt runs `OPTIMIZE` after a write with `liquid_clustered_by`
unless Predictive Optimization maintains the table. With `auto_liquid_cluster` alone, dbt leaves
clustering to Predictive Optimization. Set `skip_optimize: false` to force inline optimization
or `skip_optimize: true` to skip it. The project skip variables take precedence.

## Existing Incremental Flow

```mermaid
flowchart LR
    PRE[Run pre-hooks] --> EXIST{Existing relation?}
    EXIST -- no --> CREATE[Create target from model]
    CREATE --> NEWCFG["Apply constraints; table tags; column tags;<br/>Python tblproperties; persist docs"]

    EXIST -- yes --> REPLACE{"Existing is view, materialized view, or streaming table;\nor full refresh?"}
    REPLACE -- yes --> DROPNEEDED{"Not a replaceable Delta/Iceberg relation,\nor existing is a shallow clone?"}
    DROPNEEDED -- yes --> DROP[Drop existing relation]
    DROPNEEDED -- no --> UNSET["SQL only: unset tags on existing<br/>columns the new query removes"]
    UNSET --> RECREATE[Create or replace target from model]
    DROP --> RECREATE
    RECREATE --> WASVIEW{Existing was a view?}
    WASVIEW -- no --> REPLACECONST[Persist constraints]
    WASVIEW -- yes --> REPLACETAGS[Apply table tags]
    REPLACECONST --> REPLACETAGS
    REPLACETAGS --> REPLACECOLTAGS[Apply column tags]
    REPLACECOLTAGS --> REPLACEDOCS[Persist docs]

    REPLACE -- no --> DYNAMIC[Set dynamic overwrite mode when required]
    DYNAMIC --> DETECT[Detect configuration changes when enabled]
    DETECT --> TEMP[Create temporary relation from model]
    TEMP --> SCHEMA[Process schema changes]
    SCHEMA --> MERGE[Apply incremental strategy]
    MERGE --> CONFIG{"Configuration changes detected?"}
    CONFIG -- yes --> APPLYCFG["Apply in order: table tags; tblproperties;<br/>liquid clustering; row filter; column tags;<br/>constraints when contract-enforced and not HMS"]
    CONFIG -- no --> DOCS[Persist docs]
    APPLYCFG --> DOCS

    NEWCFG --> GRANTS[Apply grants]
    REPLACEDOCS --> GRANTS
    DOCS --> GRANTS
    GRANTS --> OPT[Optimize Delta for ZORDER or liquid clustering<br/>and managed Iceberg for liquid clustering]
    OPT --> POST[Run post-hooks]
    POST --> STATIC[Restore static overwrite mode for non-full-refresh insert_overwrite]
```

For an ordinary existing table, configuration changes are detected before the temporary relation
is built but are applied only after the incremental SQL runs. This ordering differs from V2.
On the fallback metadata path, V1 and V2 share `IncrementalTableAPI._describe_relation`: the three
constraint-specific `information_schema` queries run only when the model has an enforced contract;
the consolidated `DESCRIBE TABLE EXTENDED AS JSON` path is unchanged.

## New Incremental Flow

```mermaid
flowchart LR
    PRE[Run pre-hooks] --> LANGUAGE{Language?}
    LANGUAGE -- SQL --> INTSQL[Create intermediate relation with SQL]
    LANGUAGE -- Python --> INTPY[Create intermediate relation with Python]
    INTSQL --> EXIST{Existing relation?}
    INTPY --> EXIST

    EXIST -- no --> CREATE["create_table_at target:<br/>create schema; constraints; table tags;<br/>column tags; insert intermediate"]
    EXIST -- yes --> SHOULDREPLACE{"Existing is DLT, a view,\nor full refresh?"}
    SHOULDREPLACE -- yes --> SAFEPATH{"use_safer_relation_operations and\nexisting can be renamed?"}
    SAFEPATH -- yes --> SAFE["safe_relation_replace:<br/>create_table_at staging; back up existing;<br/>rename staging; drop backup;<br/>rename staged PK/FK; drop intermediate"]
    SAFEPATH -- no --> DROPNEEDED{"Existing is not replaceable Delta/Iceberg,\nor is a shallow clone?"}
    DROPNEEDED -- yes --> DROP[Drop existing relation]
    DROPNEEDED -- no --> UNSET["Unset tags on existing columns<br/>absent from the intermediate relation"]
    UNSET --> CREATE
    DROP --> CREATE

    SHOULDREPLACE -- no --> DYNAMIC[Set dynamic overwrite mode when required]
    DYNAMIC --> SCHEMA[Process schema changes]
    SCHEMA --> CONFIG["When incremental_apply_config_changes is enabled,<br/>process before merge: table tags; tblproperties;<br/>liquid clustering; relation comment; column comments;<br/>column tags; constraints; column masks; row filter"]
    CONFIG --> MERGE[Apply incremental strategy]

    CREATE --> GRANTS[Apply grants]
    SAFE --> GRANTS
    MERGE --> GRANTS
    GRANTS --> OPT[Optimize Delta for ZORDER or liquid clustering<br/>and managed Iceberg for liquid clustering]
    OPT --> PYCLEAN{Python model?}
    PYCLEAN -- yes --> CLEAN[Drop intermediate relation]
    PYCLEAN -- no --> POST[Run post-hooks]
    CLEAN --> POST
    POST --> STATIC[Restore static overwrite mode for non-full-refresh insert_overwrite]
```

V2 replaces only DLT relations, views, and full-refresh targets. An ordinary existing table takes
the incremental branch even when its configuration changes. Safe staging is selected only when
`use_safer_relation_operations` is enabled and the existing relation can be renamed; otherwise a
non-replaceable relation or shallow clone is dropped before `create_table_at`. Unlike the Existing
path, V2 does not call `persist_docs` — relation and column comments are handled via
`apply_config_changeset` or the create/insert path.

Safe staging renames tables, which Databricks rejects for Hive metastore managed Delta tables on
S3 unless `spark.databricks.delta.alterTable.rename.enabledOnAWS` is set on the cluster.

When a replacement drops the existing relation or uses safe staging, it calls
`cache_replaced_relation` (see the [replace flow](replace_flow.md)) after creating the table and
before post-hooks, so the model's post-hooks and later lookups in the run see the new table.
Incremental merges and `CREATE OR REPLACE` rebuilds do not touch the relation cache.

Row filters and column masks are add-only on both paths: the config diff sets the ones the model
declares and never removes others, so incremental runs and `CREATE OR REPLACE` rebuilds keep
policies the model doesn't declare. Safe staging and the drop-and-recreate paths build a new
table, so those policies are lost.
