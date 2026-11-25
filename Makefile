# Kubernetes (minikube) deployment: Flask + Redis + Redpanda + workers + nginx
IMAGE ?= lab-app:dev

.PHONY: help build load secrets deploy status test down

help:
	@echo "Targets: build load secrets deploy status test down"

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

deploy: build load secrets
	kubectl delete job topic-init --ignore-not-found
	kubectl apply -f k8s.yaml
	kubectl rollout status statefulset/redpanda --timeout=600s
	kubectl wait --for=condition=complete job/topic-init --timeout=300s
	@for d in redis web counter-worker audit-worker nginx; do kubectl rollout status deploy/$$d --timeout=300s; done
	@echo "HTTPS: https://$$(minikube ip):30443"

status:
	kubectl get pods -o wide

test:
	curl -kfsS -o /dev/null -w 'https://web -> %{http_code}\n' https://$$(minikube ip):30443/

down:
	kubectl delete -f k8s.yaml --ignore-not-found
