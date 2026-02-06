# Chapter 5: Data Processing and Transformation

## Running PySpark Code
### Install Python Dependency in Virtual Environment
```bash
cd ./pyspark_example
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
### Run the pyspark example code
```bash
python data_processing_job.py
```
### Deactivate Virtual Environment
```bash
cd ./pyspark_example
deactivate
```

## Running DBT Code Locally
### Install Python Dependency in Virtual Environment
```bash
cd ./dbt_example
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
### Steps to run the DBT + DuckDB for local testing without dependent on the BigQuery

#### DuckDB Setup
- Install duckDB cli command
```bash
brew install duckdb
```
- Command to connect DuckDB
```bash
   duckdb data/my_duckdb.duckdb
```
- DuckDB SQL command
```bash
  # Command to show the schema;
  SELECT schema_name FROM information_schema.schemata;
  # Command to exit the DuckDB SQL Shell
  .exit
```
- Command to delete the DuckDB
```bash
  rm data/my_duckdb.duckdb
```

### DBT Commands to process the data
```bash
dbt clean
dbt seed --target duckdb
dbt run --target duckdb
```

### Validate the output table
```bash
duckdb data/my_duckdb.duckdb
select * from raw_raw.customer_spend;
```

### How to Run the DBT code with BigQuery?
1. GCP BigQuery access credentials setup
```bash
export GOOGLE_APPLICATION_CREDENTIALS="/absolute/path/to/service-account-key.json"
``` 
2. Update the profiles.yml file 
- `your-gcp-project-id` with your actual GCP project.
- `your_dataset_nam`e with your BQ dataset.
- `keyfile with full path` to your service account JSON file.
3. Run DBT with bq target
```bash
dbt debug --target bq       # Optional, checks connection
dbt seed --target bq        # Load seed CSV files into BigQuery
dbt run --target bq         # Run transformations and models
dbt test --target bq        # Run tests (optional)
```
4. Validate in BigQuery UI
- Go to https://console.cloud.google.com/bigquery → verify tables like:
  - raw.purchases, raw.products, raw.customers (from seeds)
  - raw.stg_purchases, etc.
  - raw.customer_spend (final model)
