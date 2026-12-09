# Kubernetes (minikube) deployment: Flask + Redis + Redpanda + signed events
IMAGE ?= lab-app:dev

.PHONY: help build load secrets deploy status test test-good test-spoof test-forged \
        test-missing test-stale test-malformed test-burst tests logs-audit logs-dlq down

help:
	@echo "Targets: deploy status tests logs-audit logs-dlq down"
	@echo "Single test modes: test-good test-spoof test-forged test-missing test-stale test-malformed test-burst"

certs/tls.crt:
	mkdir -p certs
	openssl req -x509 -nodes -newkey rsa:2048 -days 365 \
		-keyout certs/tls.key -out certs/tls.crt \
		-subj "/CN=localhost" \
		-addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

build:
	docker build -t $(IMAGE) .

load:
	minikube image load $(IMAGE) || minikube image build -t $(IMAGE) .

secrets: certs/tls.crt
	kubectl create secret tls nginx-tls --cert=certs/tls.crt --key=certs/tls.key --dry-run=client -o yaml | kubectl apply -f -
	kubectl create configmap nginx-conf --from-file=nginx.conf --dry-run=client -o yaml | kubectl apply -f -
	@if ! kubectl get secret event-signing-secret >/dev/null 2>&1; then \
		KEY=$$(openssl rand -hex 32); \
		kubectl create secret generic event-signing-secret --from-literal=EVENT_SIGNING_SECRET="$$KEY"; \
	fi

deploy: build load secrets
	kubectl delete job topic-init --ignore-not-found
	kubectl apply -f manifests/
	kubectl rollout status statefulset/redpanda --timeout=900s
	kubectl wait --for=condition=complete job/topic-init --timeout=300s
	@for d in redis web counter-worker audit-worker nginx; do kubectl rollout status deploy/$$d --timeout=600s; done
	kubectl rollout restart deploy/nginx
	kubectl rollout status deploy/nginx --timeout=300s
	@echo "HTTPS: https://$$(minikube ip):30443"

status:
	kubectl get pods -o wide

test:
	curl -kfsS -o /dev/null -w 'https://web -> %{http_code}\n' https://$$(minikube ip):30443/

test-good:
	kubectl exec deploy/web -- python test_tools.py good

test-spoof:
	kubectl exec deploy/web -- python test_tools.py spoof

test-forged:
	kubectl exec deploy/web -- python test_tools.py forged

test-missing:
	kubectl exec deploy/web -- python test_tools.py missing

test-stale:
	kubectl exec deploy/web -- python test_tools.py stale

test-malformed:
	kubectl exec deploy/web -- python test_tools.py malformed

test-burst:
	kubectl exec deploy/web -- python test_tools.py burst 40

tests:
	@for mode in good spoof forged missing stale malformed; do \
		echo "=== test_tools.py $$mode"; \
		kubectl exec deploy/web -- python test_tools.py $$mode; \
	done
	@echo "=== test_tools.py burst 40"
	@kubectl exec deploy/web -- python test_tools.py burst 40

logs-audit:
	kubectl logs deploy/audit-worker --tail=40 | grep ALERT || true

logs-dlq:
	kubectl logs deploy/counter-worker --tail=40 | grep DLQ || true

down:
	kubectl delete -f manifests/ --ignore-not-found
