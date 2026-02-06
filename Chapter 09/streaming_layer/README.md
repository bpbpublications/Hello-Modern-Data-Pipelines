# Chapter 8: Real-Time Processing and Orchestration

## Running Example Code

### Install Python 3.11
Install Python 3.11 on your local machine.

### Install Python Dependencies in a Virtual Environment
```bash
cd ./chapter_9_case_studies_and_end_to_end_projects/case_study_1/streaming_layer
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
# Create the topic for clickstream events:
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic clickstream_demo --partitions 1 --replication-factor 1
  
# Verify - List topics
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Step 2: Run the Kafka Producer

The producer publishes events to Kafka.
* Live Click Stream Data producer.py

`File: producer_code/producer.py`
#### Command:
```bash
python producer_code/live_clickstream_producer.py
```

**This script sends clickstream events to the Kafka topic clickstream_demo using data from data/input/sample_data.jsonl.**

### Step 3: Run the Spark Streaming Processor

The Spark Structured Streaming job consumes Kafka events, performs aggregations, and writes the results.

`File: processing_code/spark_streaming.py`
#### Command:
```bash
spark-submit --driver-memory 4g --conf spark.sql.streaming.statefulOperator.allowMultiple=true --conf spark.driver.extraJavaOptions="-XX:ReservedCodeCacheSize=256m" --conf spark.sql.shuffle.partitions=8 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 processing_code/spark_streaming.py
```
#### Exception:
The job performs two aggregations:
	•	URL-wise counts → data/output/url_counts
	•	User-wise counts → data/output/user_counts

#### Checkpoint directories:
* checkpoint/clickstream_demo_cart_metrics_parquet
* checkpoint/clickstream_demo_cat_sales_parquet
* checkpoint/clickstream_demo_session_funnels_parquet
* checkpoint/clickstream_demo_top_urls_user_parquet
* checkpoint/clickstream_demo_url_conv_parquet
* checkpoint/clickstream_demo_urls_parquet
* checkpoint/clickstream_demo_users_parquet

### Step 5: Observe the Results
1. Monitor live output in the Spark console — watch aggregated click counts update in real time. 
2. Parquet outputs in:
   * data/cart_metrics
   * data/category_sales
   * data/session_funnels
   * data/top_urls_per_user
   * data/url_conversion
   * data/url_counts
   * data/user_counts
3. Stop the Kafka services once testing is complete:
  ```bash 
  docker compose down
  ```

