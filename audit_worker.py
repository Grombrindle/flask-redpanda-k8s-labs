import json
import os
import socket
import time
from collections import deque
from datetime import datetime, timezone

from kafka import KafkaConsumer

import event_security as sec

BROKERS = os.environ.get("KAFKA_BROKER", "redpanda-client:9092").split(",")
TOPIC = os.environ.get("VISITS_TOPIC", "visits-topic")
POD_NAME = os.environ.get("POD_NAME") or socket.gethostname()
WINDOW = float(os.environ.get("ANOMALY_WINDOW_SECONDS", "10"))
THRESHOLD = int(os.environ.get("ANOMALY_THRESHOLD", "20"))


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

windows = {}
last_alert = {}

print(f"[audit] pod={POD_NAME} group=audit-group window={WINDOW}s threshold={THRESHOLD}", flush=True)

for msg in consumer:
    ts = datetime.now(timezone.utc).isoformat()
    try:
        event = json.loads(msg.value.decode())
    except Exception:
        event = None
        ok, reason = False, "bad_json"
    if event is not None:
        ok, reason = sec.validate(event)

    if not ok:
        claimed = "<unparsable>"
        if isinstance(event, dict):
            claimed = event.get("pod_name", "<missing>")
        print(f"[SECURITY ALERT] reason={reason} pod={claimed} "
              f"partition={msg.partition} offset={msg.offset} ts={ts}", flush=True)
        continue

    pod = event["pod_name"]
    print(json.dumps({
        "ts": ts,
        "worker_pod": POD_NAME,
        "group": "audit-group",
        "source_pod": pod,
        "event_id": event["event_id"],
        "partition": msg.partition,
        "offset": msg.offset,
    }), flush=True)

    now = time.time()
    dq = windows.setdefault(pod, deque())
    dq.append(now)
    while dq and now - dq[0] > WINDOW:
        dq.popleft()

    if len(dq) >= THRESHOLD and now - last_alert.get(pod, 0.0) > WINDOW:
        last_alert[pod] = now
        print(f"[ANOMALY ALERT] pod={pod} count={len(dq)} window={WINDOW}s "
              f"threshold={THRESHOLD} partition={msg.partition} offset={msg.offset}", flush=True)
