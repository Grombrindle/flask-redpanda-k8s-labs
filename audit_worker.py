import os, json
from datetime import datetime, timezone
from kafka import KafkaConsumer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
TOPIC        = os.environ.get("VISITS_TOPIC", "visits-topic")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id="audit-group",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
)

print(f"[audit] listening on {TOPIC} group=audit-group", flush=True)
for msg in consumer:
    ts = datetime.now(timezone.utc).isoformat()
    try:
        cid = json.loads(msg.value.decode()).get("container_id", "<no-id>")
    except Exception:
        cid = "<malformed>"
    print(f"[audit] ts={ts} container={cid} partition={msg.partition} offset={msg.offset}", flush=True)
