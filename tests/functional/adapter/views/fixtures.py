seed_csv = """id,msg
1,hello
2,goodbye
2,yo
3,anyway
"""

view_sql = """
{{ config(materialized='view') }}
select * from {{ ref('seed') }};
"""

schema_yml = """
version: 2
models:
  - name: initial_view
    description: "This is a view"
    config:
      tblproperties:
        key: value
      databricks_tags:
        tag1: value1
    columns:
      - name: id
        description: "This is the id column"
      - name: msg
"""

no_tag_schema_yml = """
version: 2
models:
  - name: initial_view
    description: "This is a view"
    config:
      tblproperties:
        key: value
    columns:
      - name: id
        description: "This is the id column"
      - name: msg
"""

two_tag_schema_yml = """
version: 2
models:
  - name: initial_view
    description: "This is a view"
    config:
      tblproperties:
        key: value
      databricks_tags:
        tag1: value1
        tag2: value2
    columns:
      - name: id
        description: "This is the id column"
      - name: msg
"""

hive_schema_yml = """
version: 2
models:
  - name: initial_view
    description: "This is a view"
    config:
      tblproperties:
        key: value
    columns:
      - name: id
        description: "This is the id column"
      - name: msg
"""

stale_comments_schema_yml = """
version: 2
models:
  - name: initial_view
    description: "This is a view"
    config:
      tblproperties:
        key: value
      databricks_tags:
        tag1: value1
    columns:
      - name: id
        description: "This is an id column"
      - name: msg
        description: "This is the msg column"
"""

altered_view_sql = """
{{ config(materialized='view') }}
select id from {{ ref('seed') }};
"""

schema_mode_view_sql = """
{{ config(materialized='view', schema_mode='evolution') }}
select * from {{ ref('seed') }}
"""

altered_schema_mode_view_sql = """
{{ config(materialized='view', schema_mode='evolution') }}
select id from {{ ref('seed') }}
"""


view_without_tags_sql = """
{{ config(materialized='view') }}

select cast(1 as bigint) as id
"""

view_with_tags_sql = """
{{ config(
    materialized='view',
    databricks_tags={'classification': 'internal'}
) }}

select cast(1 as bigint) as id
"""


qualified_star_view_sql = """
{{ config(materialized='view') }}
select src.* from {{ ref('seed') }} as src;
"""

seed_with_extra_csv = """id,msg,extra
1,hello,a
2,goodbye,b
2,yo,c
3,anyway,d
"""

contract_view_sql = """
{{ config(materialized='view') }}
select cast(1 as bigint) as id, 'hello' as msg
"""

contract_violating_view_sql = """
{{ config(materialized='view') }}
select 'one' as id, 'hello' as msg
"""

contract_schema_yml = """
version: 2
models:
  - name: contract_view
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: bigint
      - name: msg
        data_type: string
"""

contract_changed_type_schema_yml = contract_schema_yml.replace(
    "data_type: bigint", "data_type: string"
)

column_mask_schema_yml = """
version: 2
models:
  - name: contract_view
    columns:
      - name: id
      - name: msg
        column_mask:
          function: mask_msg
"""

row_filter_schema_yml = """
version: 2
models:
  - name: contract_view
    config:
      row_filter:
        function: filter_id
        columns: [id]
    columns:
      - name: id
      - name: msg
"""

altered_lifecycle_view_sql = """
{{ config(view_update_via_alter=true) }}
select id, msg from {{ ref('seed') }}
"""

replaced_lifecycle_view_sql = """
select id, msg from {{ ref('seed') }}
"""

replace_view_override_sql = """
{% macro databricks__get_replace_view_sql(target_relation, sql) %}
  {%- set marked_sql = "select *, true as replacement_marker from (" ~ sql ~ ")" -%}
  {{ return(get_create_view_as_sql(target_relation, marked_sql)) }}
{% endmacro %}
"""

create_view_wrapper_override_sql = """
{% macro databricks__get_create_view_as_sql(relation, sql) %}
  {%- set marked_sql = "select *, '" ~ invocation_id ~ "' as override_marker from (" ~ sql ~ ")" -%}
  {{ return(create_view_as(relation, marked_sql)) }}
{% endmacro %}
"""

create_view_as_override_sql = """
{% macro databricks__create_view_as(relation, sql) %}
  create or replace view {{ relation.render() }} as
  select *, '{{ invocation_id }}' as override_marker from ({{ sql }})
{% endmacro %}
"""

override_view_sql = """
select 1 as id
"""
