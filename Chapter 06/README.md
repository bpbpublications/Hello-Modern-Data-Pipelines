# Chapter 6: Strategic Data Storage and Management

## Install Python Dependency in Virtual Environment
```bash
cd ./chapter_6_strategic_data_storage_and_management
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
## Use case: List files in a specific folder and read a JSON file from Google Cloud Storage (GCS) using google-cloud-storage and pandas.
### Login to GCP using ```gcloud auth login```
### Run the Python file to read the data from GCS.
```bash
python ./datalake_example/read_data_from_gcs.py
```
## Use case: Querying a data warehouse (BigQuery)
### Login to GCP using ```gcloud auth login``` - In not already logged In
### Run the Python file to read the data from the BigQuery.
```bash
python ./datalake_example/read_data_from_bigquery.py
```
## Use case: Interacting with a PostgreSQL transactional database

### Start PostgreSQL using Docker
Run the following command in your terminal to start a PostgreSQL container locally:
```bash
docker run --name local-postgres \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=mysecurepassword \
  -e POSTGRES_DB=retail \
  -p 5432:5432 \
  -d postgres:14
```
- This starts a PostgreSQL 14 container with a database named retail, accessible at localhost:5432.
- Note: Make sure Docker is installed and running on your machine.

### Create a sample table
After the container is running, connect to it using a PostgreSQL client (such as psql) or a Python script, and create a transactions table:
```sql
CREATE TABLE transactions (
    transaction_id VARCHAR PRIMARY KEY,
    customer_id VARCHAR,
    amount NUMERIC
);
```
- You can run this inside the container using:
```bash docker exec -it local-postgres psql -U postgres -d retail```
- Then paste the CREATE TABLE SQL inside the psql shell.

## Insert data using Python
Run the Python example code to insert the data into the PostgreSQL table.
```bash
python ./postgres_example/insert_data_into_postgres.py
```

## Validate the inserted data
Run the Python example code to fetch the data from the PostgreSQL table.
```bash
python ./postgres_example/fetch_data_from_postgres.py
```
## Deactivate Virtual Environment
```bash
cd ./chapter_6_strategic_data_storage_and_management
deactivate
```
