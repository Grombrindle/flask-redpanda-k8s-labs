import os, json
import redis
from kafka import KafkaConsumer, KafkaProducer

REDIS_HOST   = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT   = int(os.environ.get("REDIS_PORT", 6379))
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
TOPIC        = os.environ.get("VISITS_TOPIC", "visits-topic")
DLQ_TOPIC    = os.environ.get("DLQ_TOPIC", "visits-dlq")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id="counter-group",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
)
dlq = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode(),
    key_serializer=lambda k: k if isinstance(k, bytes) else (k.encode() if k else None),
    retries=3, acks='all',
)

print(f"[counter] listening on {TOPIC} group=counter-group", flush=True)
for msg in consumer:
    try:
        data = json.loads(msg.value.decode())
        cid = data.get("container_id")
        if not cid:
            raise ValueError("missing container_id")
        g = r.incr("global_counter")
        n = r.incr(f"node_counter:{cid}")
        print(f"[counter] partition={msg.partition} offset={msg.offset} container={cid} global={g} node={n}", flush=True)
    except Exception as e:
        print(f"[counter] DLQ partition={msg.partition} offset={msg.offset} err={e}", flush=True)
        try:
            dlq.send(DLQ_TOPIC, key=msg.key, value=msg.value)
        except Exception as pe:
            print(f"[counter] DLQ send failed: {pe}", flush=True)
