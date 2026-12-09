import json
import os
import socket
import time

import redis
from flask import Flask, Response
from kafka import KafkaProducer

import event_security as sec

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
BROKERS = os.environ.get("KAFKA_BROKER", "redpanda-client:9092").split(",")
TOPIC = os.environ.get("VISITS_TOPIC", "visits-topic")
POD_NAME = os.environ.get("POD_NAME") or socket.gethostname()

app = Flask(__name__)
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def retry(fn, label):
    while True:
        try:
            return fn()
        except Exception as e:
            print(f"[{label}] dependency not ready: {e}", flush=True)
            time.sleep(3)


producer = retry(lambda: KafkaProducer(
    bootstrap_servers=BROKERS,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
    acks="all",
    retries=5,
    linger_ms=5,
    max_in_flight_requests_per_connection=1,
), "web")

PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>Lab 5</title></head>
<body style="font-family:monospace;padding:24px">
<h1>Pod: <span id="pod">__POD__</span></h1>
<p>Global visits: <span id="g">__G__</span></p>
<p>Node visits: <span id="n">__N__</span></p>
<p>Events signed: HMAC-SHA256 (event_id, pod_name, timestamp)</p>
<p id="s">SSE connecting...</p>
<script>
const es = new EventSource('/events');
es.onmessage = function (e) {
  const d = JSON.parse(e.data);
  document.getElementById('pod').textContent = d.pod;
  document.getElementById('g').textContent = d.global;
  document.getElementById('n').textContent = d.node;
  document.getElementById('s').textContent = 'live via SSE';
};
es.onerror = function () {
  document.getElementById('s').textContent = 'SSE reconnecting...';
};
</script>
</body></html>
"""


@app.route("/")
def index():
    g = int(r.get("global_counter") or 0)
    n = int(r.get(f"node_counter:{POD_NAME}") or 0)
    try:
        producer.send(TOPIC, key=POD_NAME, value=sec.make_event(POD_NAME))
    except Exception as e:
        print(f"[web] produce failed: {e}", flush=True)
    body = PAGE.replace("__POD__", POD_NAME).replace("__G__", str(g)).replace("__N__", str(n))
    resp = app.make_response(body)
    resp.headers["X-Pod"] = POD_NAME
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/events")
def events():
    def stream():
        last = None
        while True:
            try:
                g = int(r.get("global_counter") or 0)
                n = int(r.get(f"node_counter:{POD_NAME}") or 0)
            except Exception:
                g, n = -1, -1
            payload = {"pod": POD_NAME, "global": g, "node": n}
            if payload != last:
                yield f"data: {json.dumps(payload)}\n\n"
                last = payload
            time.sleep(0.5)

    return Response(stream(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


@app.route("/healthz")
def healthz():
    return "ok\n"


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
