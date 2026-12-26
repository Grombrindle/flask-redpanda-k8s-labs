# Flask + Redis + Redpanda + Kubernetes

A small visitor-counter web app that grows from one Docker Compose stack into a
Kubernetes deployment with a Redpanda (Kafka API) cluster, signed events and
test tools. The git history is one commit per stage, tagged `lab1` … `lab5`.

## How the project evolved

| Tag | Date | What changed |
|---|---|---|
| `lab1` | 2026-11-04 | Flask app, Redis counter, nginx with TLS. Runs on Docker Compose. |
| `lab2` | 2026-11-04 | Adds a Redpanda broker. The web app sends visit events to `visits-topic`; a worker updates Redis counters; 3 web replicas behind nginx. |
| `lab3` | 2026-11-11 | 3-node Redpanda cluster, `topic-init` job, `counter-worker` (with DLQ) and `audit-worker`, live updates on the page (SSE). Still Docker Compose. |
| `lab4` | 2026-11-25 | Moves the whole stack to Kubernetes (minikube) in one `k8s.yaml`: ConfigMap, Redis PVC, Redpanda StatefulSet, topic-init Job, Deployments, NodePort nginx. |
| `lab5` | 2026-12-09 | Splits the manifests into 14 numbered files. Events are signed with HMAC-SHA256 and checked by the workers (spoof, forgery, stale, malformed). Adds anomaly detection and `test_tools.py`. |

Look at any stage:

```bash
git log --oneline --decorate
git checkout lab3        # Docker Compose version
git checkout lab5        # final Kubernetes version
```

## Final architecture (lab5)

```
nginx (NodePort 30080/30443, TLS)
  -> web (3 pods): Flask page, sends signed visit events
       -> Redis (global_counter, node_counter:<pod>)
       -> Redpanda visits-topic (3 brokers, StatefulSet)
            -> counter-worker: checks signature, updates Redis, bad events -> visits-dlq
            -> audit-worker:  checks signature, logs SECURITY ALERT / ANOMALY ALERT
```

Files at the final commit:

- `app.py`, `counter_worker.py`, `audit_worker.py`, `event_security.py` — app code
- `test_tools.py` — sends good and bad events
- `manifests/01..14-*.yaml` — Kubernetes objects
- `Dockerfile`, `nginx.conf`, `Makefile`

## Requirements

- Linux with Docker, `make`, `openssl`
- `minikube` and `kubectl` (for lab4/lab5); about 6 GB RAM and 2 CPUs
- Earlier Compose stages (lab1–lab3) need only Docker Compose v2

## Run the final version (Kubernetes)

```bash
minikube start --driver=docker --cpus=2 --memory=6144
make deploy          # build image lab-app:dev, load into minikube, create secrets, apply manifests
make status          # kubectl get pods -o wide
make test            # HTTPS through nginx
make tests           # good, spoof, forged, missing, stale, malformed, burst 40
make logs-audit      # audit-worker: ALERT lines
make logs-dlq        # counter-worker: DLQ lines
make down
```

Open `https://<minikube ip>:30443` in a browser. The certificate is
self-signed, so the browser shows a warning.

### Make targets

| Target | What it does |
|---|---|
| `deploy` | build + load image, create secrets, apply `manifests/`, wait for rollout |
| `status` | pod list |
| `test` | one HTTPS request to nginx |
| `tests` | run every `test_tools.py` mode |
| `test-good` / `test-spoof` / `test-forged` / `test-missing` / `test-stale` / `test-malformed` / `test-burst` | run one test mode |
| `logs-audit`, `logs-dlq` | show alert lines from the workers |
| `down` | delete all manifests |

### Test modes

| Mode | What it sends | Where to see the effect |
|---|---|---|
| `good` | correctly signed event | counter-worker `OK`, counters increase |
| `spoof` | `pod_name` changed after signing | `DLQ reason=bad_signature`, audit `SECURITY ALERT` |
| `forged` | random signature | `DLQ reason=bad_signature` |
| `missing` | event without `pod_name` | `DLQ reason=missing_fields` |
| `stale` | correctly signed event dated 1 hour ago | `DLQ reason=stale_timestamp` |
| `malformed` | non-JSON payload | `DLQ reason=bad_json` |
| `burst N` | N valid events fast | audit `ANOMALY ALERT` when count ≥ threshold in the window |

## Configuration

There is no `.env` in the Kubernetes version. Settings are in
`manifests/01-configmap.yaml` (`lab5-config`):

| Key | Default | Meaning |
|---|---|---|
| `REDIS_HOST`, `REDIS_PORT` | `redis`, `6379` | Redis address |
| `KAFKA_BROKER` | `redpanda-client:9092` | Redpanda bootstrap service |
| `VISITS_TOPIC` | `visits-topic` | topic for visit events |
| `DLQ_TOPIC` | `visits-dlq` | dead-letter topic |
| `EVENT_MAX_SKEW_SECONDS` | `30` | allowed clock skew for event timestamps |
| `ANOMALY_WINDOW_SECONDS` | `10` | anomaly window |
| `ANOMALY_THRESHOLD` | `20` | events per pod per window before `ANOMALY ALERT` |

Secrets and TLS are created at run time, not stored in git:

- `make secrets` makes a self-signed cert in `certs/` (git-ignored), creates
  the Kubernetes secret `nginx-tls` and the ConfigMap `nginx-conf`, and creates
  the secret `event-signing-secret` with a random `EVENT_SIGNING_SECRET` value
  (only if it does not exist yet).

## Run an earlier version (Docker Compose)

```bash
git checkout lab3
make up        # creates certs and .env from .env.example, then docker compose up
make test      # HTTPS request through nginx
make down
```

The Compose versions (lab1–lab3) use `.env` (variables: `REDIS_HOST`,
`REDIS_PORT`, `KAFKA_BROKER`, `VISITS_TOPIC`, `DLQ_TOPIC`, `WEB_REPLICAS`).
`.env` is git-ignored; `make up` copies `.env.example` if `.env` is missing.
The Kubernetes versions (lab4–lab5) use ConfigMaps instead.

## Notes

- The image tag in the manifests is `lab-app:dev`. Change `IMAGE=` or the
  manifests if you use another tag.
- `certs/`, `.env` and `__pycache__/` are git-ignored. No keys or passwords are
  committed.
- The Makefile targets were written for this repo; the original lab shell
  scripts are still on the lab VM, not in the repo.
