# View Flow

_Last updated: 2026-11-28_

> Views run one flow; the `use_materialization_v2` behavior flag does not change it. See
> [flow/README.md](README.md) for the flag. Source:
> `dbt/include/databricks/macros/materializations/view.sql`.

Pre-hooks and post-hooks use the shared `run_pre_hooks` / `run_post_hooks` helpers; see [hook
transaction categories](README.md#hook-transaction-categories). Replacement branches use the shared
[replace flow](replace_flow.md).

```mermaid
flowchart LR
    PRE[Run pre-hooks] --> EXIST{Existing relation?}
    EXIST -- no --> CREATE[Create view]
    CREATE --> NEWTAGS[Apply table tags]
    NEWTAGS --> NEWCOLTAGS[Apply column tags]
    NEWCOLTAGS --> DOCS[validate_persist_doc_columns]

    EXIST -- yes --> ALTERABLE{"Not full refresh, existing and target are ordinary views,\nand view_update_via_alter is true?"}
    ALTERABLE -- no --> REPLACE[replace_with_view]
    ALTERABLE -- yes --> HMS{Hive metastore?}
    HMS -- yes --> ERROR[Raise compiler error]
    HMS -- no --> VALIDATE[validate_view_model]
    VALIDATE --> CHANGES{"Configuration changes or SQL contains *?"}
    CHANGES -- no --> NOOP[execute_no_op]
    CHANGES -- yes --> REFRESH{Changes require full refresh?}
    REFRESH -- yes --> REPLACE
    REFRESH -- no --> ALTER[alter_view]

    REPLACE --> TAGS[Apply table tags]
    TAGS --> COLTAGS[Apply column tags]
    COLTAGS --> DOCS
    ALTER --> DOCS
    NOOP --> DOCS
    DOCS --> GRANTS[Apply grants]
    GRANTS --> POST[Run post-hooks]
```

`relation_should_be_altered` rejects the Hive metastore when alter-in-place was requested.
`validate_view_model` is the same check `create_view_as` runs: it rejects column masks and row
filters and asserts an enforced contract, so ALTER and no-op runs fail where CREATE would. A
replacement applies table and column tags after `get_replace_sql`; an in-place alter applies the
configuration changes returned by relation configuration comparison.

Under `dbt clone` the view is `select *` over the deferred relation, so the contract is not
asserted. Materialized views, streaming tables, and Unity Catalog tables with a row filter or column
mask (which can't be shallow-cloned) also clone as views. Under clone only view models reject a
mask or row-filter config: a clone never applies the current config's policies, and the deferred
object enforces production's policies for whoever queries the view.

When `view_update_via_alter` is enabled, SQL containing `*` is reapplied even when its text is
unchanged, so wildcard views pick up upstream column additions. The check uses the compiled SQL
already available to dbt and adds no schema-inference or metadata query. It conservatively
includes `COUNT(*)`, multiplication, and stars in comments or string literals. SQL without `*`
keeps the existing query and configuration comparison, including the no-op path when nothing
changes; upstream type changes alone do not trigger a query update for those explicit projections.
Column-comment-only changes retain their own diff path. Query updates skip that diff and instead
reapply documented comments to the columns read after `ALTER VIEW AS`, regardless of an inherited
`file_format`, so a comment change on a column the new query removed is not applied.

`schema_mode` (`binding`, `compensation`, `type evolution`, or `evolution`) renders a
`WITH SCHEMA` clause on CREATE and replacement. An in-place alter compares it with the `View Schema
Mode` that `DESCRIBE TABLE EXTENDED` reports and runs `ALTER VIEW ... WITH SCHEMA` when they
differ, and also after every `ALTER VIEW AS`, which redefines the view. Leaving `schema_mode` unset
keeps the Databricks default and never alters an existing view's mode.

CREATE and view-to-view replacement both build the view through `get_create_view_as_sql`, so
overrides of it or of `create_view_as` apply to either. Every branch then runs
`validate_persist_doc_columns`, which warns when documented columns are missing from the built
relation, before grants and post-hooks.
