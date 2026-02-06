# Chapter 4: Advance Data Ingestion and Integration

## Prerequisite Steps for Installing Docker

### Follow these steps to install Docker:
1. Download Docker Desktop:
    - Visit https://www.docker.com/products/docker-desktop
    - Choose the version for your operating system (macOS, Windows, or Linux)
2. Install and Launch Docker:
    - Run the installer and complete the setup
    - Launch Docker Desktop and ensure it is running in the background
3. Verify Installation: 
    - Open a terminal and run the bash command:
    ```
    docker --version
    docker-compose --version
    ```
    - If both commands return version numbers, Docker is successfully installed.

## Setting Up Kafka

### Steps: 
1. Go to docker folder
2. Run command `docker-compose up -d`
3. Wait a few seconds and verify all containers are running, run command: `docker ps` 

## Install the required python libraries
```
pip install -r requirements.txt
```
## Execute the Json Producer Python code
Options:
1. Open json_producer.py -> right click -> click on Run 'json_producer'
2. Run the python command
```
python json_producer.py
```
## Verify the published data
You can verify that messages have been successfully published using the Kafka console consumer:
```
docker exec -it <kafka-container-id> kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic user-events \
  --from-beginning
```
Since the messages are serialized using JSON Schema, the output may not be human-readable through the console. For proper decoding, use a JSON Schema-aware consumer or tools like Confluent REST Proxy.

## Running Spark Streaming Job to extract the data from Kafka
Run the `python kafka_json_to_file_job.py.py` script to extract the json data from Kafka, parse it and write it to the local filesystem in JSON format.

## Validate the output data
The extracted json data available under the folder `output_json/user_events/` folder.
