{{ config(materialized='view') }}

{# Build the fully-qualified glob path from the env var #}
{% set glob_path = parquet_glob('CLICK_STREAM_OUTPUT_PREFIX', postfix='session_funnels', default='data/output/', pattern='*.parquet') %}

select
  *
from read_parquet('{{ glob_path }}')