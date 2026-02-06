

# Run command to execute DBT code
## Install Python 3.11
Install Python 3.11 on your local machine.

## Install Python Dependencies in a Virtual Environment
```bash
cd ./chapter_9_case_studies_and_end_to_end_projects/case_study_1/streaming_layer
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Verify the mount
```bash
docker compose run --rm dbt bash -lc "ls -1 /opt/project/streaming_layer/data/output"
# Expect: expect stream output folder
```

## DBT RUN
```bash
docker compose run --rm dbt bash -lc "dbt deps && dbt build -s 'path:models/staging/**' && dbt build -s 'path:models/marts/**'"
```

## Verify the data (spot-checks)
```bash
# top URLs by hits (yesterday)
duckdb batch_processing_dbt_code/data/ecommerce.duckdb -c "
SELECT * FROM main.daily_top_urls
WHERE dt = CURRENT_DATE - INTERVAL 1 DAY
ORDER BY hits DESC LIMIT 10;"

# conversion rate leaderboard (yesterday)
duckdb batch_processing_dbt_code/data/ecommerce.duckdb -c "
SELECT * FROM main.daily_url_conversion
WHERE dt = CURRENT_DATE - INTERVAL 1 DAY
ORDER BY conversion_rate DESC NULLS LAST LIMIT 10;"

# category revenue last 7 days
duckdb batch_processing_dbt_code/data/ecommerce.duckdb -c "
SELECT category, SUM(revenue) AS rev_7d
FROM main.daily_category_sales
WHERE dt >= CURRENT_DATE - INTERVAL 7 DAY
GROUP BY 1 ORDER BY 2 DESC;"
```
## Add dbt tests (quick quality guardrails)
```bash
cd batch_layer
docker compose run --rm dbt bash -lc "
  dbt deps &&
  dbt build -s 'path:models/staging/**' &&
  dbt test  -s 'path:models/staging/**' 'path:models/marts/**'
"

duckdb batch_processing_dbt_code/data/ecommerce.duckdb -c "select * from main.url_counts;"
```

## Run UI
```bash
export DUCKDB_PATH="/Users/rajsingh/projects/data-pipeline-in-your-pocket/chapter_9_case_studies_and_end_to_end_projects/batch_layer/batch_processing_dbt_code/data/ecommerce.duckdb"
export CLICK_STREAM_OUTPUT_PREFIX="/Users/rajsingh/projects/data-pipeline-in-your-pocket/chapter_9_case_studies_and_end_to_end_projects/streaming_layer/data/output/"
streamlit run app.py
```

##  Set the env var for local runs
```bash
export CLICK_STREAM_OUTPUT_PREFIX="/Users/rajsingh/projects/data-pipeline-in-your-pocket/chapter_9_case_studies_and_end_to_end_projects/streaming_layer/data/output/"
# optional: make it persistent by adding the line above to ~/.zshrc or ~/.bashrc


```

```bash
docker compose up --build
```

```bash
dbt ls -s "path:models/staging/**"
dbt ls -s "path:models/marts/**"

dbt build -s "path:models/staging/**"
dbt build -s "path:models/marts/**"

dbt show -s url_conversion 
dbt show -s "path: models/marts/**"
```

## Data Verification
### Show Tables
```bash
duckdb data/ecommerce.duckdb -c  "SHOW ALL TABLES;"
```
### Fetch DuckDB Records
```bash
duckdb data/ecommerce.duckdb -c  "select * from main.category_sales;"
duckdb data/ecommerce.duckdb -c  "select * from main.cumulative_users;"
duckdb data/ecommerce.duckdb -c  "select * from main.daily_category_sales;"
duckdb data/ecommerce.duckdb -c  "select * from main.daily_top_urls;"
duckdb data/ecommerce.duckdb -c  "select * from main.daily_top_urls_per_user;"
duckdb data/ecommerce.duckdb -c  "select * from main.daily_url_conversion;"
duckdb data/ecommerce.duckdb -c  "select * from main.monthly_category_sales;"
duckdb data/ecommerce.duckdb -c  "select * from main.new_vs_returning_users;"
duckdb data/ecommerce.duckdb -c  "select * from main.session_funnels;"
duckdb data/ecommerce.duckdb -c  "select * from main.top_urls_per_user;"
duckdb data/ecommerce.duckdb -c  "select * from main.url_conversion;"
duckdb data/ecommerce.duckdb -c  "select * from main.url_counts;"
```