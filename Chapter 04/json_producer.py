import json
from confluent_kafka import Producer

# Kafka producer configuration
producer_conf = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_conf)

# Read events from input file
with open("input_data/user_events.json", "r") as f:
    records = [json.loads(line) for line in f]

topic = "user-events-json"

# Produce each record to Kafka
for record in records:
    json_str = json.dumps(record)
    producer.produce(topic=topic, value=json_str)
    print("Produced:", json_str)

producer.flush()