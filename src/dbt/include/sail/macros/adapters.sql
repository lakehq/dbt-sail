{% macro sail__list_relations_without_caching(relation) %}
  {{ return(spark__list_relations_without_caching(relation)) }}
{% endmacro %}

{% macro sail__get_columns_in_relation_raw(relation) -%}
  {{ return(spark__get_columns_in_relation_raw(relation)) }}
{% endmacro %}

{% macro sail__get_columns_in_relation(relation) -%}
  {{ return(adapter.get_columns_in_relation(relation)) }}
{% endmacro %}

{# dbt-spark's clone materialization looks up the view macro by adapter name. #}
{% materialization view, adapter='sail' -%}
  {{ return(materialization_view_spark()) }}
{%- endmaterialization %}

{% macro sail__partition_cols(label, required=false) -%}
  {# During the initial microbatch run the cached relation has no provider yet. #}
  {% if label == 'partition' and config.get('file_format') == 'iceberg' %}
    {{ return('') }}
  {% endif %}
  {{ return(spark__partition_cols(label, required)) }}
{%- endmacro %}
