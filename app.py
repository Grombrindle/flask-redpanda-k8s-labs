import os, socket, json
from flask import Flask
from kafka import KafkaProducer
import redis

app = Flask(__name__)

REDIS_HOST   = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT   = int(os.environ.get("REDIS_PORT", 6379))
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda:9092")
TOPIC        = os.environ.get("VISITS_TOPIC", "visits-topic")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode(),
    retries=5,
    linger_ms=5,
)
hostname = socket.gethostname()

@app.route("/")
def index():
    # READ path: instant read, no side effects
    global_count = int(r.get("global_counter") or 0)
    node_count   = int(r.get(f"node_counter:{hostname}") or 0)
    # WRITE path: fire-and-forget event
    producer.send(TOPIC, {"container_id": hostname})
    return (f"<h1>Container: {hostname}</h1>"
            f"<p>Global visits: {global_count}</p>"
            f"<p>Node visits: {node_count}</p>")

@app.route("/healthz")
def healthz():
    return "ok\n"

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
