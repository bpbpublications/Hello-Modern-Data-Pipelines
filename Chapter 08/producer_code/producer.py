import json, time, argparse
from confluent_kafka import Producer

def delivery_report(err, msg):
    if err: print(f"Delivery failed: {err}")
    else:   print(f"Sent to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

def main():
    ap = argparse.ArgumentParser(description="Clickstream Producer (confluent-kafka)")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="clickstream_demo")
    ap.add_argument("--file", default="./data/input/sample_data.jsonl")
    ap.add_argument("--delay", type=float, default=0.5)
    args = ap.parse_args()

    p = Producer({"bootstrap.servers": args.bootstrap})

    with open(args.file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                evt = json.loads(line)
            except json.JSONDecodeError:
                print("Skipping bad line:", line)
                continue

            key = (evt.get("user_id") or "unknown").encode("utf-8")
            val = json.dumps(evt).encode("utf-8")
            p.produce(args.topic, value=val, key=key, callback=delivery_report)
            p.poll(0)
            time.sleep(args.delay)

    p.flush()
    print("Done producing")

if __name__ == "__main__":
    main()