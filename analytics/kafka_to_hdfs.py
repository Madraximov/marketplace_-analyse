import json
import os
from datetime import datetime
from kafka import KafkaConsumer

# ====== CONFIG ======
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"   # ← ВАЖНО
TOPICS = ["products.raw", "client.events"]
BASE_PATH = "hdfs/data_lake/raw"
# ====================

def get_output_path(topic: str) -> str:
    date = datetime.utcnow().strftime("%Y-%m-%d")
    topic_dir = topic.replace(".", "_")
    path = f"{BASE_PATH}/{topic_dir}/dt={date}"
    os.makedirs(path, exist_ok=True)
    return f"{path}/data.json"

def main():
    print("INGESTION STARTED", flush=True)

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="kafka-to-hdfs"
    )

    for message in consumer:
        print(f"RECEIVED MESSAGE FROM {message.topic}", flush=True)

        output_file = get_output_path(message.topic)

        with open(output_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(message.value, ensure_ascii=False) + "\n")

        print(f"Saved event to {output_file}", flush=True)

if __name__ == "__main__":
    main()
