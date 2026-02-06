{{ config(materialized='view') }}
select
  max(_file) as latest_file,
  max(modified) as last_modified_utc
from (
  select filename as _file, from_unixtime(file_mtime) as modified
  from duckdb__glob('/opt/project/streaming_layer/data/output/**.parquet')
);