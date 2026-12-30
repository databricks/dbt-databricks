overwrite_partitions_sql = """
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='part',
) }}
select id, part from values
  {% if is_incremental() %} (20, 'b') {% else %} (1, 'a'), (2, 'b') {% endif %}
  as t(id, part)
"""

failing_sql = """
-- depends_on: {{ ref('overwrite_partitions') }}
{{ config(materialized='table') }}
select cast(raise_error('expected failure') as int) as id
"""

merge_sql = """
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='id') }}
select id, {{ 2 if is_incremental() else 1 }} as run from {{ ref('overwrite_partitions') }}
"""

creates_temp_view_sql = """
{{ config(
    materialized='table',
    pre_hook="create or replace temporary view session_marker as select 7 as id",
) }}
select 1 as id
"""

reads_temp_view_sql = """
-- depends_on: {{ ref('creates_temp_view') }}
{{ config(materialized='table') }}
select id from session_marker
"""
