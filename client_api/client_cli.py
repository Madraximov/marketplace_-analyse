import sys
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

command = sys.argv[1]
value = sys.argv[2]

event = {
    "event_type": command,
    "value": value,
    "timestamp": "2026-01-14T10:00:00Z"
}

producer.send("client.events", event)
producer.flush()

print("✔ Client event sent")
