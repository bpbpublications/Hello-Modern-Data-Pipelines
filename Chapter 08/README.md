# Chapter 8: Real-Time Processing and Orchestration

## Running Example Code

### Install Python 3.11
Install Python 3.11 on your local machine.

### Install Python Dependencies in a Virtual Environment
```bash
cd ./chapter_8_real_time_processing_and_orchestration
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Overview
In this hands-on lab, you will construct a simplified real-time data pipeline that captures, processes, and aggregates website clickstream events.
This lab demonstrates how ingestion, streaming, and aggregation come together in a modern real-time architecture.

#### Overview of the Implementation Steps
	1.	Set up Kafka – Launch Kafka and Zookeeper using Docker Compose for event ingestion.
	2.	Define configuration and sample data – Store configuration and input clickstream samples.
	3.	Run the Kafka producer – Stream click events to Kafka topics.
	4.	Run the Spark Structured Streaming job – Read, process, and aggregate events in real time.
	5.	Observe results – View real-time console output and verify stored Parquet files.

### Step 1: Start Kafka Using Docker Compose

Launch Kafka and Zookeeper containers.

`File: docker-compose.yml`
#### Command:
```bash
docker compose up -d
```
#### Verify services:
```bash
docker compose ps
Create the topic for clickstream events:
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic clickstream_demo --partitions 1 --replication-factor 1
```
### Step 2: Define Configuration and Sample Data

Configuration and sample files used for the lab are available under:
* config/config.json
* data/input/sample_data.jsonl

These files contain connection settings and simulated clickstream events.

### Step 3: Run the Kafka Producer

The producer publishes events to Kafka.

`File: producer_code/producer.py`
#### Command:
```bash
python producer_code/producer.py
```
**This script sends clickstream events to the Kafka topic clickstream_demo using data from data/input/sample_data.jsonl.**

### Step 4: Run the Spark Streaming Processor

The Spark Structured Streaming job consumes Kafka events, performs aggregations, and writes the results.

`File: processing_code/spark_streaming.py`
#### Command:
```bash
spark-submit processing_code/spark_streaming.py
```
#### Exception:
The job performs two aggregations:
	•	URL-wise counts → data/output/url_counts
	•	User-wise counts → data/output/user_counts

#### Checkpoint directories:
* checkpoint/clickstream_demo_urls
* checkpoint/clickstream_demo_urls_parquet
* checkpoint/clickstream_demo_users
* checkpoint/clickstream_demo_users_parquet

### Step 5: Observe the Results
1. Monitor live output in the Spark console — watch aggregated click counts update in real time. 
2. Parquet outputs in:
   * data/output/url_counts 
   * data/output/user_counts 
3. Stop the Kafka services once testing is complete:
  ```bash 
  docker compose down
  ```

### Folder Structure Overview
```python
chapter_8_real_time_processing_and_orchestration/
│
├── config/
│   └── config.json
│
├── data/
│   ├── input/
│   │   └── sample_data.jsonl
│   └── output/
│       ├── url_counts/
│       └── user_counts/
│
├── producer_code/
│   └── producer.py
│
├── processing_code/
│   └── spark_streaming.py
│
├── checkpoint/
│   ├── clickstream_demo_urls/
│   ├── clickstream_demo_urls_parquet/
│   ├── clickstream_demo_users/
│   └── clickstream_demo_users_parquet/
│
└── docker-compose.yml
```

### Summary

This lab demonstrates a full real-time clickstream pipeline:
* Kafka for streaming ingestion
* Python producer for event publishing
* Spark Structured Streaming for aggregation
* Parquet output for persistent analytics

You can expand this setup to include advanced windowing, sessionization, and join operations to model real production streaming systems.
