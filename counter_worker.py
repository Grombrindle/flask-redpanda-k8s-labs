import json
import os
import socket
import time

import redis
from kafka import KafkaConsumer, KafkaProducer

import event_security as sec

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
BROKERS = os.environ.get("KAFKA_BROKER", "redpanda-client:9092").split(",")
TOPIC = os.environ.get("VISITS_TOPIC", "visits-topic")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "visits-dlq")
POD_NAME = os.environ.get("POD_NAME") or socket.gethostname()

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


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
    group_id="counter-group",
    client_id=POD_NAME,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
), "counter")

dlq = retry(lambda: KafkaProducer(
    bootstrap_servers=BROKERS,
    acks="all",
    retries=5,
    max_in_flight_requests_per_connection=1,
), "counter-dlq")

print(f"[counter] pod={POD_NAME} group=counter-group topic={TOPIC} skew={sec.MAX_SKEW}s", flush=True)

for msg in consumer:
    try:
        event = json.loads(msg.value.decode())
    except Exception:
        event = None
        ok, reason = False, "bad_json"
    if event is not None:
        ok, reason = sec.validate(event)

    if not ok:
        dlq.send(DLQ_TOPIC, key=msg.key, value=msg.value,
                 headers=[("dlq_reason", reason.encode())])
        dlq.flush()
        print(f"[counter] DLQ reason={reason} partition={msg.partition} offset={msg.offset}", flush=True)
        continue

    pod = event["pod_name"]
    g = r.incr("global_counter")
    n = r.incr(f"node_counter:{pod}")
    print(f"[counter] OK partition={msg.partition} offset={msg.offset} "
          f"pod={pod} global={g} node={n}", flush=True)
