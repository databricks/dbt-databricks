from dbt.tests.adapter.constraints import fixtures

constraints_yml = fixtures.model_schema_yml.replace("text", "string").replace("primary key", "")

model_fk_constraint_schema_yml = """
version: 2
models:
  - name: my_model
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        description: hello
        constraints:
          - type: not_null
          - type: primary_key
          - type: check
            expression: (id > 0)
          - type: check
            expression: id >= 1
          - type: foreign_key
            to: ref('foreign_key_model')
            to_columns: ["id"]
        data_tests:
          - unique
      - name: color
        data_type: string
      - name: date_day
        data_type: string
  - name: my_model_error
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        description: hello
        constraints:
          - type: not_null
          - type: primary_key
          - type: check
            expression: (id > 0)
        data_tests:
          - unique
      - name: color
        data_type: string
      - name: date_day
        data_type: string
  - name: my_model_wrong_order
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        description: hello
        constraints:
          - type: not_null
          - type: primary_key
          - type: check
            expression: (id > 0)
        data_tests:
          - unique
      - name: color
        data_type: string
      - name: date_day
        data_type: string
  - name: my_model_wrong_name
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        description: hello
        constraints:
          - type: not_null
          - type: primary_key
          - type: check
            expression: (id > 0)
        data_tests:
          - unique
      - name: color
        data_type: string
      - name: date_day
        data_type: string
  - name: foreign_key_model
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        constraints:
          - type: primary_key
"""


incremental_foreign_key_schema_yml = """
version: 2

models:
  - name: raw_numbers
    config:
      contract:
        enforced: true
      materialized: table
    columns:
        - name: n
          data_type: integer
          constraints:
            - type: primary_key
            - type: not_null
  - name: stg_numbers
    config:
      contract:
        enforced: true
      materialized: incremental
      on_schema_change: append_new_columns
      unique_key: n
    columns:
      - name: n
        data_type: integer
        constraints:
          - type: foreign_key
            name: fk_n
            expression: (n) REFERENCES {schema}.raw_numbers
"""

parent_foreign_key = """
version: 2

models:
  - name: parent_table
    config:
      materialized: table
      on_schema_change: fail
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_example__parent_table
  - name: child_table
    config:
      materialized: incremental
      on_schema_change: fail
      contract:
        enforced: true
    constraints:
      - type: primary_key
        name: pk_example__child_table
        columns: ["id"]
      - type: not_null
        columns: ["id", "name", "parent_id"]
      - type: foreign_key
        name: fk_example__child_table_1
        columns: ["parent_id"]
        to: ref('parent_table')
        to_columns: ["id"]
    columns:
      - name: id
        data_type: integer
      - name: name
        data_type: string
      - name: parent_id
        data_type: integer
"""

parent_sql = """
select 1 as id
"""

child_sql = """
 -- depends_on: {{ ref('parent_table') }}

select 2 as id, 'name' as name, 1 as parent_id
"""


my_model_sql = """
{{
  config(
    materialized = "table",
    use_safer_relation_operations = true
  )
}}

select
  1 as id,
  'blue' as color,
  '2019-01-01' as date_day
"""


column_constraint_gate_parent_sql = "select cast(1 as int) as id"

_column_constraint_gate_parent_model_yml = """\
  - name: parent_table
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_parent_table
"""

column_constraint_gate_child_sql = """
select
  cast(x'00' as binary) as hashkey,
  cast('2026-01-01' as timestamp) as load_timestamp,
  cast('seed' as string) as record_source,
  cast(1 as int) as id
"""

column_constraint_gate_child_schema_yml = f"""
version: 2
models:
{_column_constraint_gate_parent_model_yml}  - name: child_table
    config:
      materialized: table
    constraints:
      - type: primary_key
        name: pk_child_table
        columns: ["hashkey", "load_timestamp"]
        warn_unsupported: false
    columns:
      - name: hashkey
        constraints:
          - type: not_null
      - name: load_timestamp
        constraints:
          - type: not_null
      - name: record_source
      - name: id
        constraints:
          - type: foreign_key
            name: fk_child_table_id
            to: ref('parent_table')
            to_columns: [id]
"""

column_constraint_gate_child_with_contract_sql = """
{{ config(materialized='incremental') }}
select
  cast(x'00' as binary) as hashkey,
  cast('2026-01-01' as timestamp) as load_timestamp,
  cast('seed' as string) as record_source,
  cast(1 as int) as id
"""

column_constraint_gate_child_with_contract_schema_yml = f"""
version: 2
models:
{_column_constraint_gate_parent_model_yml}  - name: child_with_contract
    config:
      materialized: incremental
      on_schema_change: append_new_columns
      contract:
        enforced: true
    constraints:
      - type: primary_key
        name: pk_child_with_contract
        columns: ["hashkey", "load_timestamp"]
        warn_unsupported: false
    columns:
      - name: hashkey
        data_type: binary
        constraints:
          - type: not_null
      - name: load_timestamp
        data_type: timestamp
        constraints:
          - type: not_null
      - name: record_source
        data_type: string
      - name: id
        data_type: int
        constraints:
          - type: foreign_key
            name: fk_child_with_contract_id
            to: ref('parent_table')
            to_columns: [id]
"""


# Contract-enforced table child carrying PRIMARY KEY + FOREIGN KEY + NOT NULL, so all
# three constraint kinds can be observed in information_schema after create. Reuses the
# column_constraint_gate parent (a table with a PK to satisfy the FK reference).
v1_contract_child_table_sql = """
{{ config(materialized='table') }}
select
  cast(1 as int) as id,
  cast('name' as string) as name,
  cast(1 as int) as parent_id
"""

v1_contract_child_table_schema_yml = f"""
version: 2
models:
{_column_constraint_gate_parent_model_yml}  - name: v1_contract_child
    config:
      materialized: table
      contract:
        enforced: true
    constraints:
      - type: primary_key
        name: pk_v1_contract_child
        columns: ["id"]
      - type: foreign_key
        name: fk_v1_contract_child_parent
        columns: ["parent_id"]
        to: ref('parent_table')
        to_columns: ["id"]
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
      - name: name
        data_type: string
        constraints:
          - type: not_null
      - name: parent_id
        data_type: int
        constraints:
          - type: not_null
"""


# Contract-enforced `type: custom` constraint, rendered verbatim as
# `add constraint <name> <expression>` and observable as a delta.constraints.* property.
custom_constraint_model_sql = """
{{ config(materialized="table") }}
select 1 as id, 'blue' as color
"""

custom_constraint_schema_yml = """
version: 2
models:
  - name: custom_constraint_model
    config:
      contract:
        enforced: true
    constraints:
      - type: custom
        name: custom_id_positive
        expression: "CHECK (id > 0)"
    columns:
      - name: id
        data_type: int
      - name: color
        data_type: string
"""

incremental_rely_pk_cascade_schema_yml = """
version: 2
models:
  - name: rely_parent
    config:
      materialized: incremental
      unique_key: n
      on_schema_change: append_new_columns
      contract:
        enforced: true
    columns:
      - name: n
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            expression: RELY
  - name: rely_child
    config:
      materialized: table
      contract:
        enforced: true
    constraints:
      - type: foreign_key
        name: fk_rely_child
        columns: ["parent_n"]
        to: ref('rely_parent')
        to_columns: ["n"]
    columns:
      - name: parent_n
        data_type: int
        constraints:
          - type: not_null
      - name: child_id
        data_type: int
"""

incremental_custom_rely_pk_cascade_schema_yml = """
version: 2
models:
  - name: custom_rely_parent
    config:
      materialized: incremental
      unique_key: n
      on_schema_change: append_new_columns
      contract:
        enforced: true
    constraints:
      - type: custom
        name: pk_custom_rely_parent
        expression: "PRIMARY KEY (`n`, `ts` TIMESERIES) RELY"
    columns:
      - name: n
        data_type: int
        constraints:
          - type: not_null
      - name: ts
        data_type: timestamp
        constraints:
          - type: not_null
  - name: custom_rely_child
    config:
      materialized: table
      contract:
        enforced: true
    constraints:
      - type: foreign_key
        name: fk_custom_rely_child
        columns: ["parent_n", "parent_ts"]
        to: ref('custom_rely_parent')
        to_columns: ["n", "ts"]
    columns:
      - name: parent_n
        data_type: int
        constraints:
          - type: not_null
      - name: parent_ts
        data_type: timestamp
        constraints:
          - type: not_null
      - name: child_id
        data_type: int
"""

incremental_rely_pk_parent_sql = """
select 1 as n
"""

incremental_rely_pk_child_sql = """
-- depends_on: {{ ref('rely_parent') }}

select 1 as parent_n, 10 as child_id
"""

incremental_multiple_fk_schema_yml = """
version: 2
models:
  - name: multi_fk_parent
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_multi_fk_parent
  - name: multi_fk_child
    config:
      materialized: incremental
      unique_key: child_id
      on_schema_change: append_new_columns
      contract:
        enforced: true
    columns:
      - name: child_id
        data_type: int
      - name: parent_a
        data_type: int
        constraints:
          - type: foreign_key
            to: ref('multi_fk_parent')
            to_columns: ["id"]
      - name: parent_b
        data_type: int
        constraints:
          - type: foreign_key
            to: ref('multi_fk_parent')
            to_columns: ["id"]
"""

incremental_multiple_fk_parent_sql = """
select 1 as id
"""

incremental_multiple_fk_child_sql = """
-- depends_on: {{ ref('multi_fk_parent') }}

select 1 as child_id, 1 as parent_a, 1 as parent_b
"""

incremental_custom_rely_pk_parent_sql = """
select 1 as n, timestamp'2026-01-01' as ts
"""

incremental_custom_rely_pk_child_sql = """
-- depends_on: {{ ref('custom_rely_parent') }}

select 1 as parent_n, timestamp'2026-01-01' as parent_ts, 10 as child_id
"""


def _incremental_contract_off_pk_schema_yml(enforced):
    return f"""
version: 2
models:
  - name: contract_off_pk
    config:
      materialized: incremental
      unique_key: id
      on_schema_change: append_new_columns
      contract:
        enforced: {enforced}
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_contract_off
"""


incremental_contract_off_pk_enforced_schema_yml = _incremental_contract_off_pk_schema_yml("true")
incremental_contract_off_pk_unenforced_schema_yml = _incremental_contract_off_pk_schema_yml("false")

incremental_contract_off_pk_sql = """
select 1 as id
"""


check_constraint_model_sql = """
{{ config(materialized='table') }}
select 1 as id, 'blue' as color
"""

check_constraint_schema_yml = """
version: 2
models:
  - name: check_constraint_model
    config:
      contract:
        enforced: true
    constraints:
      - type: check
        name: id_is_positive
        expression: id > 0
    columns:
      - name: id
        data_type: int
      - name: color
        data_type: string
"""

incremental_v2_unnamed_pk_cascade_schema_yml = """
version: 2
models:
  - name: v2_unnamed_pk_parent
    config:
      materialized: incremental
      unique_key: n
      on_schema_change: append_new_columns
      contract:
        enforced: true
    columns:
      - name: n
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
  - name: v2_unnamed_pk_child
    config:
      materialized: table
      contract:
        enforced: true
    constraints:
      - type: foreign_key
        name: fk_v2_unnamed_pk_child
        columns: ["parent_n"]
        to: ref('v2_unnamed_pk_parent')
        to_columns: ["n"]
    columns:
      - name: parent_n
        data_type: int
        constraints:
          - type: not_null
      - name: child_id
        data_type: int
"""

incremental_v2_unnamed_pk_parent_sql = """
select 1 as n
"""

incremental_v2_unnamed_pk_child_sql = """
-- depends_on: {{ ref('v2_unnamed_pk_parent') }}

select 1 as parent_n, 10 as child_id
"""

safer_replace_unnamed_keys_schema_yml = """
version: 2
models:
  - name: safer_keys_parent
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
  - name: safer_keys_child
    config:
      materialized: incremental
      unique_key: child_id
      on_schema_change: append_new_columns
      use_safer_relation_operations: true
      contract:
        enforced: true
    columns:
      - name: child_id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
      - name: parent_id
        data_type: int
        constraints:
          - type: foreign_key
            to: ref('safer_keys_parent')
            to_columns: ["id"]
"""

safer_replace_unnamed_keys_parent_sql = """
select 1 as id
"""

safer_replace_unnamed_keys_child_sql = """
-- depends_on: {{ ref('safer_keys_parent') }}

select 1 as child_id, 1 as parent_id
"""

safer_replace_table_keys_schema_yml = """
version: 2
models:
  - name: safer_table_unnamed_pk
    config:
      materialized: table
      use_safer_relation_operations: true
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
  - name: safer_table_named_pk
    config:
      materialized: table
      use_safer_relation_operations: true
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: safer_table_named_pk_pk
"""

safer_replace_table_keys_sql = """
select 1 as id
"""

safer_replace_failure_parent_sql = """
select 1 as id
"""

safer_replace_failure_child_sql = """
-- depends_on: {{ ref('safer_failure_parent') }}

select 1 as id
"""

safer_replace_failure_child_updated_sql = """
-- depends_on: {{ ref('safer_failure_parent') }}

select 2 as id
"""


def _safer_replace_failure_schema_yml(child_constraints):
    return f"""
version: 2
models:
  - name: safer_failure_parent
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: id
        data_type: int
  - name: safer_failure_child
    config:
      materialized: table
      use_safer_relation_operations: true
      contract:
        enforced: true
{child_constraints}    columns:
      - name: id
        data_type: int
"""


safer_replace_failure_schema_yml = _safer_replace_failure_schema_yml("")

safer_replace_failure_invalid_fk_schema_yml = _safer_replace_failure_schema_yml(
    """    constraints:
      - type: foreign_key
        columns: [id]
        to: ref('safer_failure_parent')
        to_columns: [id]
"""
)

safer_replace_self_reference_sql = """
select 1 as id, 1 as parent_id
"""

safer_replace_self_reference_updated_sql = """
select 2 as id, 2 as parent_id
"""


def _safer_replace_self_reference_schema_yml(foreign_key):
    return f"""
version: 2
models:
  - name: safer_self_ref
    config:
      materialized: table
      use_safer_relation_operations: true
      contract:
        enforced: true
    constraints:
      - type: primary_key
        columns: [id]
{foreign_key}    columns:
      - name: id
        data_type: int
        constraints:
          - type: not_null
      - name: parent_id
        data_type: int
"""


safer_replace_self_reference_schema_yml = _safer_replace_self_reference_schema_yml("")

safer_replace_self_reference_fk_schema_yml = _safer_replace_self_reference_schema_yml(
    """      - type: foreign_key
        columns: [parent_id]
        to: source('self_ref', 'safer_self_ref')
        to_columns: [id]
"""
)

# A model can't ref() itself, so the self-referencing FK points at a source for its own table.
safer_replace_self_reference_sources_yml = """
version: 2
sources:
  - name: self_ref
    database: "{{ target.database }}"
    schema: "{{ target.schema }}"
    tables:
      - name: safer_self_ref
"""

quoted_key_columns_parent_sql = """
select 1 as `Id`
"""

quoted_key_columns_child_sql = """
select 1 as `Item Id`, 1 as `Parent Id`
"""

quoted_key_columns_schema_yml = """
version: 2
models:
  - name: quoted_key_columns_parent
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: Id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_quoted_key_columns_parent
  - name: quoted_key_columns_child
    config:
      materialized: table
      contract:
        enforced: true
    columns:
      - name: Item Id
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
            name: pk_quoted_key_columns_child
      - name: Parent Id
        data_type: int
        constraints:
          - type: foreign_key
            name: fk_quoted_key_columns_child
            to: ref('quoted_key_columns_parent')
            to_columns: [Id]
"""
