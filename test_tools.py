import json
import os
import sys
import time

from kafka import KafkaProducer

import event_security as sec

BROKERS = os.environ.get("KAFKA_BROKER", "redpanda-client:9092").split(",")
TOPIC = os.environ.get("VISITS_TOPIC", "visits-topic")
POD_NAME = os.environ.get("POD_NAME", "test-producer")

p = KafkaProducer(bootstrap_servers=BROKERS, acks="all", retries=5,
                  max_in_flight_requests_per_connection=1)


def send(value):
    raw = value if isinstance(value, bytes) else json.dumps(value).encode()
    p.send(TOPIC, key=POD_NAME.encode(), value=raw)
    p.flush()


mode = sys.argv[1] if len(sys.argv) > 1 else "good"

if mode == "good":
    e = sec.make_event(POD_NAME)
    send(e)
    print("sent valid event", e["event_id"])
elif mode == "spoof":
    e = sec.make_event(POD_NAME)
    e["pod_name"] = "web-impersonated"
    send(e)
    print("sent tampered event: pod_name changed after signing")
elif mode == "forged":
    e = sec.make_event(POD_NAME)
    e["signature"] = "0" * 64
    send(e)
    print("sent forged signature")
elif mode == "missing":
    send({"event_id": "x", "timestamp": time.time(), "signature": "0" * 64})
    print("sent event missing pod_name")
elif mode == "stale":
    send(sec.make_event(POD_NAME, timestamp=time.time() - 3600))
    print("sent correctly signed event dated 1 hour ago")
elif mode == "malformed":
    send(b"this-is-not-json")
    print("sent non-JSON payload")
elif mode == "burst":
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 40
    for _ in range(n):
        p.send(TOPIC, key=POD_NAME.encode(),
               value=json.dumps(sec.make_event(POD_NAME)).encode())
    p.flush()
    print(f"sent {n} valid signed events for pod={POD_NAME}")
else:
    print("modes: good | spoof | forged | missing | stale | malformed | burst [N]")
    sys.exit(1)
