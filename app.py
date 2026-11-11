import os, socket, json, time
from flask import Flask, Response, render_template_string
from kafka import KafkaProducer
import redis

app = Flask(__name__)

REDIS_HOST   = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT   = int(os.environ.get("REDIS_PORT", 6379))
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
TOPIC        = os.environ.get("VISITS_TOPIC", "visits-topic")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode(),
    key_serializer=lambda k: k.encode() if isinstance(k, str) else k,
    retries=5, linger_ms=5, acks='all',
)
hostname = socket.gethostname()

PAGE = """
<!DOCTYPE html><html><body>
<h1>Page served by: {{ hostname }}</h1>
<p>Node visits (snapshot): {{ node_count }}</p>
<p>Global visits: <span id="global">{{ global_count }}</span></p>
<hr>
<p>SSE connected to: <span id="sse_container">connecting...</span></p>
<p>SSE Node visits: <span id="node">-</span></p>
<script>
const es = new EventSource('/events');
es.onmessage = (e) => {
  const d = JSON.parse(e.data);
  document.getElementById('global').textContent = d.global;
  document.getElementById('node').textContent = d.node;
  document.getElementById('sse_container').textContent = d.container;
};
es.onerror = () => { document.getElementById('sse_container').textContent = 'reconnecting...'; };
</script>
</body></html>
"""

@app.route("/")
def index():
    g = int(r.get("global_counter") or 0)
    n = int(r.get(f"node_counter:{hostname}") or 0)
    producer.send(TOPIC, key=hostname, value={"container_id": hostname})
    return render_template_string(PAGE, hostname=hostname, global_count=g, node_count=n)

@app.route("/events")
def events():
    def stream():
        last = None
        while True:
            g = int(r.get("global_counter") or 0)
            n = int(r.get(f"node_counter:{hostname}") or 0)
            payload = {"global": g, "node": n, "container": hostname}
            if payload != last:
                yield f"data: {json.dumps(payload)}\n\n"
                last = payload
            time.sleep(0.5)
    return Response(stream(), mimetype="text/event-stream")

@app.route("/healthz")
def healthz():
    return "ok\n"

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
