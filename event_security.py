import hashlib
import hmac
import json
import os
import time
import uuid

SECRET = os.environ.get("EVENT_SIGNING_SECRET", "").encode()
if not SECRET:
    raise RuntimeError("EVENT_SIGNING_SECRET is not set; refusing to run")

MAX_SKEW = float(os.environ.get("EVENT_MAX_SKEW_SECONDS", "30"))
SIGN_FIELDS = ("event_id", "pod_name", "timestamp")


def canonical(event):
    return json.dumps(
        {k: event[k] for k in SIGN_FIELDS},
        sort_keys=True,
        separators=(",", ":"),
    ).encode()


def sign(event):
    return hmac.new(SECRET, canonical(event), hashlib.sha256).hexdigest()


def make_event(pod_name, timestamp=None):
    event = {
        "event_id": str(uuid.uuid4()),
        "pod_name": pod_name,
        "timestamp": time.time() if timestamp is None else timestamp,
    }
    event["signature"] = sign(event)
    return event


def validate(event):
    if not isinstance(event, dict):
        return False, "bad_schema"
    for k in SIGN_FIELDS:
        if k not in event:
            return False, "bad_schema"
    if not isinstance(event["event_id"], str) or not event["event_id"]:
        return False, "bad_schema"
    if not isinstance(event["pod_name"], str) or not event["pod_name"]:
        return False, "bad_schema"
    if isinstance(event["timestamp"], bool) or not isinstance(event["timestamp"], (int, float)):
        return False, "bad_schema"
    sig = event.get("signature")
    if not isinstance(sig, str) or len(sig) != 64:
        return False, "bad_schema"
    if not hmac.compare_digest(sign(event), sig):
        return False, "bad_signature"
    if abs(time.time() - float(event["timestamp"])) > MAX_SKEW:
        return False, "stale_timestamp"
    return True, "ok"
