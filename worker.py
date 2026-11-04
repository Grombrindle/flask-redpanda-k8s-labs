import os, json
import redis
from kafka import KafkaConsumer

REDIS_HOST   = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT   = int(os.environ.get("REDIS_PORT", 6379))
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda:9092")
TOPIC        = os.environ.get("VISITS_TOPIC", "visits-topic")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id="worker-group",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode()),
)

print(f"[worker] listening on {TOPIC} via {KAFKA_BROKER}", flush=True)
for msg in consumer:
    cid = msg.value.get("container_id", "unknown")
    g = r.incr("global_counter")
    n = r.incr(f"node_counter:{cid}")
    print(f"[worker] offset={msg.offset} container={cid} global={g} node={n}", flush=True)
