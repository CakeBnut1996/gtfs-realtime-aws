{% materialization schema_view, adapter='redshift' %}
    {% set existing_relation = load_cached_relation(this) %}
    {% set target_relation = this.incorporate(type='view').include(database=false) %}

    {{ run_hooks(pre_hooks, inside_transaction=False) }}
    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {% if existing_relation is not none %}
        {% do adapter.drop_relation(existing_relation.include(database=false)) %}
    {% endif %}

    {% call statement('main') %}
        create view {{ target_relation }} as (
            {{ sql }}
        ) with no schema binding
    {% endcall %}

    {{ run_hooks(post_hooks, inside_transaction=True) }}
    {% do adapter.commit() %}
    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

{% materialization schema_hourly_table, adapter='redshift' %}
    {% set existing_relation = load_cached_relation(this) %}
    {% set target_relation = this.incorporate(type='table').include(database=false) %}

    {{ run_hooks(pre_hooks, inside_transaction=False) }}
    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {# Redshift does not support IF NOT EXISTS with CREATE TABLE AS. #}
    {% if existing_relation is none %}
        {% call statement('create_target') %}
            create table {{ target_relation }} as
            select * from ({{ sql }}) as hourly_rows where false
        {% endcall %}
    {% endif %}

    {% call statement('delete_window') %}
        delete from {{ target_relation }}
        where hour >= timestamp '{{ var("window_start") }}'
          and hour < timestamp '{{ var("window_end") }}'
    {% endcall %}

    {% call statement('main') %}
        insert into {{ target_relation }}
        {{ sql }}
    {% endcall %}

    {{ run_hooks(post_hooks, inside_transaction=True) }}
    {% do adapter.commit() %}
    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

{% test not_null_schema_qualified(model, column_name) %}
    select {{ column_name }}
    from {{ model.include(database=false) }}
    where {{ column_name }} is null
{% endtest %}
