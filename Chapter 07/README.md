# Chapter 7: Ensuring Data Quality, Governance, and Security

## Running Example code
### Install Python Dependency in Virtual Environment
```bash
cd ./chapter_7_ensuring_data_quality_governance_and_security
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
### Run the Data Quality example code using Python Great Expectations library
```bash
python ./great_expectations_example/data_validation_in_python.py
```

### Run the Data Quality example code using PySpark and Amazon Deequ library
```bash
python ./pydeequ_example/data_validation_in_pyspark.py
```

### Deactivate Virtual Environment
```bash
cd ./chapter_7_ensuring_data_quality_governance_and_security
deactivate
```