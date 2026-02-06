{% macro parquet_glob(root_env_var, postfix='', pattern='*.parquet', default='data/output') -%}
  {# Read the env var with a fallback #}
  {% set root = env_var(root_env_var, default) %}

  {# Normalize: remove trailing slash from root #}
  {% if root.endswith('/') %}
    {% set root = root[:-1] %}
  {% endif %}

  {# Normalize: remove leading slash from postfix #}
  {% if postfix.startswith('/') %}
    {% set postfix = postfix[1:] %}
  {% endif %}

  {# Build full path: <root>/<postfix>/<pattern> or <root>/<pattern> if no postfix #}
  {% if postfix %}
    {% set full = root ~ '/' ~ postfix ~ '/' ~ pattern %}
  {% else %}
    {% set full = root ~ '/' ~ pattern %}
  {% endif %}

  {{ return(full) }}
{%- endmacro %}