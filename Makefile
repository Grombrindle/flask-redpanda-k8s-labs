# Stack on Docker Compose (Flask + Redis + nginx, later with Redpanda)
.PHONY: up down ps logs test

certs/server.crt:
	mkdir -p certs
	openssl req -x509 -nodes -newkey rsa:2048 -days 365 \
		-keyout certs/server.key -out certs/server.crt \
		-subj "/CN=localhost"

up: certs/server.crt
	@[ -f .env ] || cp .env.example .env
	docker compose up -d --build

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

test:
	curl -kfsS -o /dev/null -w 'https://localhost -> %{http_code}\n' https://localhost/
