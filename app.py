import os, socket, threading
from flask import Flask
import redis

app = Flask(__name__)
r = redis.Redis(
    host=os.environ.get("REDIS_HOST", "redis"),
    port=int(os.environ.get("REDIS_PORT", 6379)),
    decode_responses=True,
)
lock = threading.Lock()
local_count = 0
hostname = socket.gethostname()

@app.route("/")
def index():
    global local_count
    with lock:
        local_count += 1
        global_count = r.incr("global_counter")
    return (f"<h1>Container: {hostname}</h1>"
            f"<p>Global counter: {global_count}</p>"
            f"<p>Node counter: {local_count}</p>")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
