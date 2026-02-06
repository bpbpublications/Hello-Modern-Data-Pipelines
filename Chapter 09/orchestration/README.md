# Chapter 9: Case Study and end to end project

## How to run Orchestration Layer

### Install Python 3.11
Install Python 3.11 on your local machine.

### Install Python Dependencies in a Virtual Environment
```bash
cd ./chapter_9_case_studies_and_end_to_end_projects/orchestration/
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```


### How to run everything
cd chapter_9_case_studies_and_end_to_end_projects/orchestration

# 1) Set the Environment Variable
```bash
export DUCKDB_PATH=/Users/rajsingh/projects/data-pipeline-in-your-pocket/chapter_9_case_studies_and_end_to_end_projects/batch_layer/batch_processing_dbt_code/data/ecommerce.duckdb
```
# 2) Build both airflow + streamlit images
```bash
docker compose build
```

# 3) Start the stack
```bash
docker compose up
```

# 4) Stop the stack
```bash
docker compose down
```

# Troubleshoot Q&A
**Ques: Viz UI showing exception "....Conflicting lock is held in...."**
    - ```Exception: duckdb.IOException: IO Error: Could not set lock on file 
    "/Users/rajsingh/projects/data-pipeline-in-your-pocket/chapter_9_case_studies_and_end_to_end_projects/batch_layer/batch_processing_dbt_code/data/ecommerce.duckdb": 
    Conflicting lock is held in /opt/homebrew/Cellar/python@3.11/3.11.13_1/Frameworks/Python.framework/Versions/3.11/Resources/Python.app/Contents/MacOS/Python 
    (PID 97392) by user rajsingh. See also https://duckdb.org/docs/stable/connect/concurrency```
    
   **Ans**:
   - Grap the PID <number> from the exception log
   - Run command to find the PID - ```ps -p <number> -o pid,command```
   - Run ```kill -9 <number>```


