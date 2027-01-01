# Materialized View Flow

_Last updated: 2026-11-21_

> Materialized views do **not** use the `use_materialization_v2` flag — there is a single path.
> Source: `dbt/include/databricks/macros/materializations/materialized_view.sql`.

The materialized view materialization is structurally identical to the
[streaming table flow](streaming_table_flow.md): it computes a single `build_sql` for the one
scenario it is in (create / full replace / refresh / alter / no-op), then executes it or
short-circuits to a no-op. Only the underlying SQL helpers differ
(`get_create_materialized_view_as_sql`, `refresh_materialized_view`,
`get_alter_materialized_view_as_sql`).

```mermaid
flowchart TD
    START[Load existing relation] --> PRE["Run pre-hooks (outside transaction)"]
    PRE --> DECIDE{Determine scenario}

    DECIDE -- "no existing relation" --> CREATE[get_create_materialized_view_as_sql]
    DECIDE -- "full refresh OR\nexisting is not a\nmaterialized view" --> REPLACE[get_replace_sql\n（see replace flow）]
    DECIDE -- "otherwise" --> DRIFT["Detect query schema drift<br/>(drift forces full refresh on any changes)"]
    DRIFT --> CFG{Configuration\nchanges or drift?}

    CFG -- "neither" --> AUTO{refresh.auto_refreshed?}
    CFG -- "drift only +\non_configuration_change=apply" --> DRIFTREPLACE[get_replace_sql]
    AUTO -- yes --> NOOPSQL[build_sql = ''\n（skip manual REFRESH）]
    AUTO -- no --> REFRESH[refresh_materialized_view]

    CFG -- "changes +\non_configuration_change=apply" --> ALTER["get_alter_materialized_view_as_sql<br/>in-place: changed tags only,<br/>then REFRESH unless auto_refreshed<br/>config replacement: DDL + full tags"]
    CFG -- "changes + continue" --> WARN[Warn; build_sql = '']
    CFG -- "changes + fail" --> FAIL[raise_fail_fast_error]
    CFG -- "changes + other value" --> INVALID["Raise compiler error:<br/>Unexpected configuration scenario"]

    CREATE --> TAGS[Append full table and column tag statements]
    REPLACE --> TAGS
    DRIFTREPLACE --> TAGS
    TAGS --> CHECK
    REFRESH --> CHECK
    ALTER --> CHECK
    NOOPSQL --> CHECK
    WARN --> CHECK
    CHECK{build_sql empty?}
    CHECK -- yes --> NOOP[execute_no_op\n（no server change）]
    CHECK -- no --> INTX["Run pre-hooks (inside transaction)"]
    INTX --> EXEC["execute_multiple_statements(build_sql)"]
    EXEC --> DOCS["validate_persist_doc_columns<br/>(warn on documented columns missing from the relation)"]
    DOCS --> GRANTS[Apply grants]
    GRANTS --> POSTIN["Run post-hooks (inside transaction)"]
    NOOP --> POSTOUT
    POSTIN --> POSTOUT["Run post-hooks (outside transaction)"]
```

Notes:

- See the [streaming table flow](streaming_table_flow.md) notes — the scenario selection, no-op
  handling, `on_configuration_change` semantics, and delegation to the shared
  [replace flow](replace_flow.md) are the same.
- Table- and column-tag changesets contain only changed keys; unchanged columns and unchanged keys
  within changed columns are omitted. Ordinary refreshes and unrelated alters do not reapply tags.
- An in-place alter ends with `refresh_materialized_view` unless the desired schedule is
  auto-refreshed (`every` / `on_update`), so a configuration change never skips the run's data
  refresh. Unlike the streaming table in-place path, auto-refreshed MVs are not refreshed.
- Query schema drift (`dlt_inferred_query_schema_changed`) counts as a configuration change that
  REFRESH cannot reconcile. Under `apply`, drift alone replaces the MV, and drift with component
  changes makes the alter a full replacement. `continue` and `fail` behave as for any change.
- Every create or replacement path, including the drift-only replacement, appends the complete
  desired table and column tag state through
  `get_set_tag_statements` while building the statement list. The execution macro only executes
  that completed list.
- Row filters are add-only. Refresh-only runs leave policies untouched, and in-place alters
  (`ALTER` statements) set the declared filter without removing others. A replacement runs
  `CREATE OR REPLACE MATERIALIZED VIEW` by default, or builds a new MV under
  `use_safer_relation_operations` or a `partition_by` change; either way, Databricks drops the
  policies the new definition omits.
- `expectations` are rendered by `get_create_materialized_view_as_sql` and diffed through the
  `dbt.expectations_hash` table property (see the [streaming table](streaming_table_flow.md)
  notes). A change to them is a configuration change that replaces the materialized view.
