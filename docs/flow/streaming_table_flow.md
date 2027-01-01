# Streaming Table Flow

_Last updated: 2026-11-21_

> Streaming tables do **not** use the `use_materialization_v2` flag — there is a single path.
> Source: `dbt/include/databricks/macros/materializations/streaming_table.sql`.
> [Materialized views](materialized_view_flow.md) follow the same shape.

The materialization computes a single `build_sql` describing the one scenario it is in (create /
full replace / refresh / alter / no-op), then either executes it or short-circuits to a no-op when
nothing needs to change.

```mermaid
flowchart TD
    START[Load existing relation] --> PRE["Run pre-hooks (outside transaction)"]
    PRE --> DECIDE{Determine scenario}

    DECIDE -- "no existing relation" --> CREATE[get_create_streaming_table_as_sql]
    DECIDE -- "full refresh OR\nexisting is not a\nstreaming table" --> REPLACE[get_replace_sql\n（see replace flow）]
    DECIDE -- "otherwise" --> CFG{Configuration\nchanges?}

    CFG -- "none" --> AUTO{refresh.auto_refreshed?}
    AUTO -- yes --> NOOPSQL[build_sql = ''\n（skip manual REFRESH）]
    AUTO -- no --> REFRESH[refresh_streaming_table]

    CFG -- "changes +\non_configuration_change=apply" --> ALTER["get_alter_streaming_table_as_sql<br/>in-place: changed tags only<br/>config replacement: DDL + full tags"]
    CFG -- "changes + continue" --> WARN[Warn; build_sql = '']
    CFG -- "changes + fail" --> FAIL[raise_fail_fast_error]
    CFG -- "changes + other value" --> INVALID["Raise compiler error:<br/>Unexpected configuration scenario"]

    CREATE --> TAGS[Append full table and column tag statements]
    REPLACE --> TAGS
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

- **Scenario selection** happens in `streaming_table_get_build_sql`, which returns a SQL string, a
  statement list for some replacement paths, or an empty string for no-op handling.
- **No-op re-runs**: when there are no configuration changes and the streaming table is
  auto-refreshed, `build_sql` is empty and the run resolves to `execute_no_op` — no manual
  `REFRESH` is issued.
- **`on_configuration_change`** governs what happens when config drift is detected:
  `apply` alters in place, `continue` warns and skips, `fail` raises immediately.
- **Replace** (full refresh, or the existing relation is not a streaming table) delegates to the
  shared [replace flow](replace_flow.md).
- Table- and column-tag changesets contain only changed keys; unchanged columns and unchanged keys
  within changed columns are omitted even though structural components retain their existing
  full-state handling.
- Ordinary refreshes and unrelated alters do not reapply tags. Every create or replacement path
  appends the complete desired table and column tag state through `get_set_tag_statements` while
  building the statement list. The execution macro only executes that completed list.
- Configuration diff reads table tags through the Unity Catalog Entity Tag Assignments API;
  column tags continue to use `information_schema`. If the API denies access (for example, a token
  without the `unity-catalog` scope), table tags for the rest of the run are read from
  `information_schema` instead.
- Row filters are add-only in dbt's own statements: refresh-only runs leave policies untouched,
  and dbt never issues a drop. But every in-place config change re-issues
  `CREATE OR REFRESH STREAMING TABLE` before setting the declared filter, and a replacement
  builds a new table; Databricks drops the policies those definitions omit.
- **Expectations** (`expectations` config) are diffed through a fingerprint, because Databricks
  returns their expressions rewritten. Every `CREATE` and every in-place `CREATE OR REFRESH`
  declares the configured list together with a `dbt.expectations_hash` table property holding its
  hash, and the configuration diff compares that property with the hash of the model's list. A
  difference is a configuration change that is applied in place and affects only rows processed
  afterwards.
