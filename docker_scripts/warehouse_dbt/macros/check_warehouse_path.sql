{# Run before every build: sample and partial runs may only go to a separate file, never the real one. #}
{% macro check_warehouse_path() %}
    {% if execute and var('include_sample', false)
          and target.path.replace('\\', '/').split('/')[-1] == 'warehouse.duckdb' %}
        {{ exceptions.raise_compiler_error(
            "include_sample reads sample and partial runs: set WAREHOUSE_PATH to a test file "
            ~ "(e.g. /data/warehouse/warehouse_test.duckdb), not " ~ target.path) }}
    {% endif %}
{% endmacro %}
