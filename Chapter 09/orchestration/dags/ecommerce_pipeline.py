from datetime import datetime, timedelta
import os, glob, time, subprocess
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

CLICK_PREFIX = os.environ.get("CLICK_STREAM_OUTPUT_PREFIX", "/opt/project/streaming_layer/data/output")
DBT_DIR = os.environ.get("DBT_PROJ_DIR", "/opt/project/batch_layer/batch_processing_dbt_code")

def wait_for_parquet(min_dirs=3, timeout_min=10):
    """
    Wait until at least `min_dirs` staging folders contain parquet files.
    Keeps it simple: url_counts, url_conversion, category_sales, etc.
    """
    start = time.time()
    targets = [
        "url_counts", "url_conversion", "category_sales",
        "cart_metrics", "session_funnels", "top_urls_per_user"
    ]
    while True:
        ready = 0
        for t in targets:
            path = os.path.join(CLICK_PREFIX, t, "*.parquet")
            if glob.glob(path):
                ready += 1
        if ready >= min_dirs:
            return True
        if time.time() - start > timeout_min * 60:
            raise TimeoutError(f"Timed out waiting for parquet in {CLICK_PREFIX}")
        time.sleep(10)

default_args = {
    "owner": "data-pipelines",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ecommerce_batch_refresh",
    start_date=datetime(2025, 1, 1),
    schedule="*/15 * * * *",     # every 15 minutes; tune as you like
    catchup=False,
    default_args=default_args,
    description="Refresh DuckDB marts from streaming parquet outputs",
    tags=["chapter9", "ecommerce"],
) as dag:

    wait_for_stream = PythonOperator(
        task_id="wait_for_stream_outputs",
        python_callable=wait_for_parquet,
        op_kwargs={"min_dirs": 3, "timeout_min": 15},
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && dbt deps",
    )

    dbt_build_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"cd {DBT_DIR} && dbt build -s 'path:models/staging/**'",
    )

    dbt_build_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"cd {DBT_DIR} && dbt build -s 'path:models/marts/**'",
    )

    dbt_tests = BashOperator(
        task_id="dbt_tests",
        bash_command=f"cd {DBT_DIR} && dbt test -s 'path:models/staging/**' 'path:models/marts/**'",
    )

    wait_for_stream >> dbt_deps >> dbt_build_staging >> dbt_build_marts >> dbt_tests