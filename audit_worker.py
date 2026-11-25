import json
import os
import socket
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer

BROKERS = os.environ.get("KAFKA_BROKER", "redpanda-client:9092").split(",")
TOPIC = os.environ.get("VISITS_TOPIC", "visits-topic")
POD_NAME = os.environ.get("POD_NAME") or socket.gethostname()


def retry(fn, label):
    while True:
        try:
            return fn()
        except Exception as e:
            print(f"[{label}] dependency not ready: {e}", flush=True)
            time.sleep(3)


consumer = retry(lambda: KafkaConsumer(
    TOPIC,
    bootstrap_servers=BROKERS,
    group_id="audit-group",
    client_id=POD_NAME,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
), "audit")

print(f"[audit] pod={POD_NAME} group=audit-group topic={TOPIC}", flush=True)

for msg in consumer:
    ts = datetime.now(timezone.utc).isoformat()
    try:
        pod = json.loads(msg.value.decode()).get("pod_name", "<missing>")
    except Exception:
        pod = "<malformed>"
    print(json.dumps({
        "ts": ts,
        "worker_pod": POD_NAME,
        "group": "audit-group",
        "source_pod": pod,
        "partition": msg.partition,
        "offset": msg.offset,
    }), flush=True)
