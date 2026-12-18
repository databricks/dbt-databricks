{% materialization incremental, adapter='databricks', supported_languages=['sql', 'python'] -%}
  {{ log("MATERIALIZING INCREMENTAL") }}

  {%- set catalog_relation = adapter.build_catalog_relation(config.model) -%}

  {% set existing_relation = load_relation_with_metadata(this) %}
  {% set target_relation = this.incorporate(type='table') %}
  {% set incremental_strategy = get_incremental_strategy(catalog_relation.file_format) %}
  {% set grant_config = config.get('grants') %}
  {% set full_refresh = should_full_refresh() %}
  {% set partition_by = config.get('partition_by') %}
  {% set language = model['language'] %}
  {% set on_schema_change = incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') %}
  {% set is_delta = (catalog_relation.file_format == 'delta' and existing_relation.is_delta) %}
  {% set is_iceberg = (catalog_relation.file_format == 'iceberg' and existing_relation.is_iceberg) %}
  {% set is_replaceable_format = is_delta or is_iceberg %}
  {% set compiled_code = adapter.clean_sql(model['compiled_code']) %}

  {% if use_materialization_v2() %}
    {{ log("USING V2 MATERIALIZATION") }}
    {#-- Set vars --#}
    {% set safe_create = config.get('use_safer_relation_operations', False) | as_bool  %}
    {{ log("Safe create: " ~ safe_create) }}
    {% set should_replace = existing_relation.is_dlt or existing_relation.is_view or full_refresh %}
    {% set is_replaceable = existing_relation.can_be_replaced and is_replaceable_format %}

    {% set intermediate_relation = make_intermediate_relation(target_relation) %}
    {% set staging_relation = make_staging_relation(target_relation) %}

    {{ run_pre_hooks() }}

    {% call statement('main', language=language) %}
      {{ get_create_intermediate_table(intermediate_relation, compiled_code, language) }}
    {% endcall %}

    {#-- Incremental run logic --#}
    {%- if existing_relation is none -%}
      {{ log("No existing relation found") }}
      {{ create_table_at(target_relation, intermediate_relation, compiled_code) }}
    {%- elif should_replace -%}
      {{ log("Existing relation found that requires replacement") }}
      {% if safe_create and existing_relation.can_be_renamed %}
        {{ log("Safe create enabled and relation can be renamed") }}
        {{ safe_relation_replace(existing_relation, staging_relation, intermediate_relation, compiled_code) }}
        {% do cache_replaced_relation(target_relation) %}
      {% else %}
        {#-- Relation must be dropped & recreated --#}
        {% set drop_existing = not is_replaceable or existing_relation.is_shallow_clone %}
        {% if drop_existing %} {#-- Delta uses `create or replace` below, except a shallow clone must be dropped --#}
          {{ log("Dropping existing relation, as it is not replaceable") }}
          {% do adapter.drop_relation(existing_relation) %}
        {% else %}
          {{ unset_tags_on_removed_columns(existing_relation, adapter.get_columns_in_relation(intermediate_relation) | map(attribute='name') | list) }}
        {% endif %}
        {{ log("Replacing target relation") }}
        {{ create_table_at(target_relation, intermediate_relation, compiled_code) }}
        {% if drop_existing %}
          {% do cache_replaced_relation(target_relation) %}
        {% endif %}
      {% endif %}
    {%- else -%}
      {{ log("Existing relation found, proceeding with incremental work")}}
      {#-- Set Overwrite Mode to DYNAMIC for subsequent incremental operations --#}
      {%- if incremental_strategy == 'insert_overwrite' and partition_by -%}
        {{ set_overwrite_mode('DYNAMIC') }}
      {%- endif -%}
      {#-- Relation must be merged --#}
      {%- do process_schema_changes(on_schema_change, intermediate_relation, existing_relation) -%}
      {%- set existing_config = process_config_changes(target_relation, existing_relation) -%}
      {%- set target_column_names = insert_overwrite_target_column_names(incremental_strategy, existing_config) -%}
      {%- if target_column_names is none -%}
        {% set build_sql = get_build_sql(incremental_strategy, target_relation, intermediate_relation) %}
      {%- else -%}
        {% set build_sql = get_build_sql(incremental_strategy, target_relation, intermediate_relation, target_column_names) %}
      {%- endif -%}
      {%- if language == 'sql' -%}
        {#-- Check if build_sql is a list (multi-statement strategy) or a string (single statement) --#}
        {%- if build_sql is sequence and build_sql is not string -%}
          {%- for sql_statement in build_sql -%}
            {%- call statement('main') -%}
              {{ sql_statement }}
            {%- endcall -%}
          {%- endfor -%}
        {%- else -%}
          {%- call statement('main') -%}
            {{ build_sql }}
          {%- endcall -%}
        {%- endif -%}
      {%- elif language == 'python' -%}
        {%- call statement_with_staging_table('main', intermediate_relation) -%}
          {{ build_sql }}
        {%- endcall -%}
      {%- endif -%}
    {%- endif -%}

    {#-- Validate every create, replace, and merge path. --#}
    {% do validate_persist_doc_columns(target_relation, model) %}

    {% set should_revoke = should_revoke(existing_relation, full_refresh_mode) %}
    {% do apply_grants(target_relation, grant_config, should_revoke) %}
    {% do optimize(target_relation) %}

    {% if language == 'python' %}
      {{ drop_relation_if_exists(intermediate_relation) }}
    {% endif %}

    {{ run_post_hooks() }}

  {% else %}
    {%- set tblproperties = config.get('tblproperties') -%}
    {%- set tags = config.get('databricks_tags') -%}
    {% set temp_relation = make_temp_relation(target_relation) %}
    {% set incremental_predicates = config.get('predicates') or config.get('incremental_predicates') %}
    {%- set unique_key = config.get('unique_key') -%}

    {#-- Run pre-hooks --#}
    {{ run_pre_hooks() }}
    {#-- Incremental run logic --#}
    {%- if existing_relation is none -%}
      {#-- Relation must be created --#}
      {%- call statement('main', language=language) -%}
        {{ create_table_as(False, target_relation, compiled_code, language) }}
      {%- endcall -%}
      {% do persist_constraints(target_relation, model) %}
      {% do apply_tags(target_relation, tags) %}
      {% set column_tags = adapter.get_column_tags_from_model(config.model) %}
      {% if column_tags and column_tags.set_column_tags %}
        {{ apply_column_tags(target_relation, column_tags) }}
      {% endif %}
      {%- if language == 'python' -%}
        {%- do apply_tblproperties(target_relation, tblproperties) %}
      {%- endif -%}

      {% do persist_docs(target_relation, model, for_relation=language=='python') %}
    {%- elif existing_relation.is_view or existing_relation.is_materialized_view or existing_relation.is_streaming_table or should_full_refresh() -%}
      {#-- Relation must be dropped & recreated --#}
      {% set drop_existing = not is_replaceable_format or existing_relation.is_shallow_clone %}
      {% if drop_existing %} {#-- Delta/Iceberg uses `create or replace` below, except a shallow clone must be dropped --#}
        {% do adapter.drop_relation(existing_relation) %}
      {% elif language == 'sql' %}
        {{ unset_tags_on_removed_columns(existing_relation, get_columns_in_query(compiled_code)) }}
      {% endif %}
      {%- call statement('main', language=language) -%}
        {{ create_table_as(False, target_relation, compiled_code, language) }}
      {%- endcall -%}
      {% if drop_existing %}
        {% do cache_replaced_relation(target_relation) %}
      {% endif %}

      {% if not existing_relation.is_view %}
        {% do persist_constraints(target_relation, model) %}
      {% endif %}
      {% do apply_tags(target_relation, tags) %}
      {% set column_tags = adapter.get_column_tags_from_model(config.model) %}
      {% if column_tags and column_tags.set_column_tags %}
        {{ apply_column_tags(target_relation, column_tags) }}
      {% endif %}
      {% do persist_docs(target_relation, model, for_relation=language=='python') %}
    {%- else -%}
      {#-- Set Overwrite Mode to DYNAMIC for subsequent incremental operations --#}
      {%- if incremental_strategy == 'insert_overwrite' and partition_by -%}
        {{ set_overwrite_mode('DYNAMIC') }}
      {%- endif -%}
      {#-- Relation must be merged --#}
      {%- set _configuration_changes = none -%}
      {%- set _existing_config = none -%}
      {%- if config.get('incremental_apply_config_changes', True) | as_bool -%}
        {%- set model_config = adapter.get_config_from_model(config.model) -%}
        {%- set _existing_config = adapter.get_relation_config(existing_relation, model_config) -%}
        {%- set _configuration_changes = model_config.get_changeset(_existing_config) -%}
      {%- endif -%}
      {%- call statement('create_temp_relation', language=language) -%}
        {{ create_table_as(True, temp_relation, compiled_code, language) }}
      {%- endcall -%}
      {%- do process_schema_changes(on_schema_change, temp_relation, existing_relation) -%}
      {%- set strategy_sql_macro_func = adapter.get_incremental_strategy_macro(context, incremental_strategy) -%}
      {%- set strategy_arg_dict = ({
              'target_relation': target_relation,
              'temp_relation': temp_relation,
              'unique_key': unique_key,
              'dest_columns': none,
              'incremental_predicates': incremental_predicates}) -%}
      {%- set target_column_names = insert_overwrite_target_column_names(incremental_strategy, _existing_config) -%}
      {%- if target_column_names is not none -%}
        {%- do strategy_arg_dict.update({'databricks_target_column_names': target_column_names}) -%}
      {%- endif -%}
      {%- set build_sql = strategy_sql_macro_func(strategy_arg_dict) -%}
      {%- if language == 'sql' -%}
        {#-- Check if build_sql is a list (multi-statement strategy) or a string (single statement) --#}
        {%- if build_sql is sequence and build_sql is not string -%}
          {%- for sql_statement in build_sql -%}
            {%- call statement('main') -%}
              {{ sql_statement }}
            {%- endcall -%}
          {%- endfor -%}
        {%- else -%}
          {%- call statement('main') -%}
            {{ build_sql }}
          {%- endcall -%}
        {%- endif -%}
      {%- elif language == 'python' -%}
        {%- call statement_with_staging_table('main', temp_relation) -%}
          {{ build_sql }}
        {%- endcall -%}
        {#--
        This is yucky.
        See note in dbt-spark/dbt/include/spark/macros/adapters.sql
        re: python models and temporary views.

        Also, why does not either drop_relation or adapter.drop_relation work here?!
        --#}
      {%- endif -%}
      {% if _configuration_changes is not none %}
        {% set tags = _configuration_changes.changes.get("tags", None) %}
        {% set tblproperties = _configuration_changes.changes.get("tblproperties", None) %}
        {% set liquid_clustering = _configuration_changes.changes.get("liquid_clustering") %}
        {% set row_filter = _configuration_changes.changes.get("row_filter") %}
        {% set constraints = _configuration_changes.changes.get("constraints") %}
        {% set column_tags = _configuration_changes.changes.get("column_tags") %}
        {% if tags is not none %}
          {% do apply_tags(target_relation, tags.set_tags) %}
        {%- endif -%}
        {% if tblproperties is not none %}
          {% do apply_tblproperties(target_relation, tblproperties.tblproperties) %}
        {%- endif -%}
        {% if liquid_clustering is not none %}
          {% do apply_liquid_clustered_cols(target_relation, liquid_clustering, existing_relation) %}
        {% endif %}
        {% if row_filter is not none %}
          {{ apply_row_filter(target_relation, row_filter) }}
        {% endif %}
        {% if column_tags %}
          {{ apply_column_tags(target_relation, column_tags) }}
        {% endif %}
        {#- Incremental constraint application requires information_schema access (see fetch_*_constraints macros) -#}
        {% set contract_config = config.get('contract') %}
        {% if constraints and contract_config and contract_config.enforced and not target_relation.is_hive_metastore() %}
          {{ apply_constraints(target_relation, constraints) }}
        {% endif %}
      {%- endif -%}
      {% do persist_docs(target_relation, model, for_relation=True) %}
    {%- endif -%}

    {% set should_revoke = should_revoke(existing_relation, full_refresh_mode) %}
    {% do apply_grants(target_relation, grant_config, should_revoke) %}
    {% do optimize(target_relation) %}

    {{ run_post_hooks() }}
  {%- endif -%}

  {%- if incremental_strategy == 'insert_overwrite' and not full_refresh -%}
    {{ set_overwrite_mode('STATIC') }}
  {%- endif -%}

  {{ return({'relations': [target_relation]}) }}

{%- endmaterialization %}

{% macro set_overwrite_mode(value) %}
  {% if adapter.is_cluster() %}
    {%- call statement('Setting partitionOverwriteMode: ' ~ value) -%}
      set spark.sql.sources.partitionOverwriteMode = {{ value }}
    {%- endcall -%}
  {% else %}
    {{ exceptions.warn("insert_overwrite is supported on SQL warehouses with DBR 17.1+. On older DBR versions, this strategy would be equivalent to using the table materialization.") }}
  {% endif %}
{% endmacro %}

{% macro get_build_sql(incremental_strategy, target_relation, intermediate_relation, target_column_names=none) %}
  {%- set unique_key = config.get('unique_key') -%}
  {%- set incremental_predicates = config.get('predicates') or config.get('incremental_predicates') -%}
  {%- set strategy_sql_macro_func = adapter.get_incremental_strategy_macro(context, incremental_strategy) -%}
  {%- set strategy_arg_dict = ({
          'target_relation': target_relation,
          'temp_relation': intermediate_relation,
          'unique_key': unique_key,
          'dest_columns': none,
          'incremental_predicates': incremental_predicates}) -%}
  {%- if target_column_names is not none -%}
    {%- do strategy_arg_dict.update({'databricks_target_column_names': target_column_names}) -%}
  {%- endif -%}
  {% do return(strategy_sql_macro_func(strategy_arg_dict)) %}
{% endmacro %}

{#-- Target column names from the config diff's DESCRIBE, so a keyed BY NAME REPLACE ON insert_overwrite
     with on_schema_change=ignore can skip its own. none keeps every other run on the legacy path. --#}
{% macro insert_overwrite_target_column_names(incremental_strategy, existing_config) %}
  {%- if incremental_strategy == 'insert_overwrite'
        and (config.get('partition_by') or config.get('liquid_clustered_by'))
        and (adapter.is_cluster() or adapter.behavior.use_replace_on_for_insert_overwrite)
        and adapter.has_dbr_capability('insert_by_name_replace_on')
        and incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') == 'ignore'
        and existing_config is not none and existing_config is not string -%}
    {% do return(existing_config.config['column_comments'].comments.keys() | list) %}
  {%- endif -%}
  {% do return(none) %}
{% endmacro %}

{% macro process_config_changes(target_relation, existing_relation=none) %}
  {% set existing_config = none %}
  {% set apply_config_changes = config.get('incremental_apply_config_changes', True) | as_bool %}
  {% if apply_config_changes %}
    {%- set model_config = adapter.get_config_from_model(config.model) -%}
    {%- set existing_config = adapter.get_relation_config(target_relation, model_config) -%}
    {%- set configuration_changes = model_config.get_changeset(existing_config) -%}
    {{ apply_config_changeset(target_relation, model, configuration_changes, existing_relation) }}
  {% endif %}
  {% do return(existing_config) %}
{% endmacro %}