.PHONY: up down logs test backfill detect api

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f

test:
	python -m pytest -v

backfill:
	python -m producer.network_producer --mode backfill --hours 6

detect:
	python -m detector.runner --once

api:
	uvicorn api.main:app --host 0.0.0.0 --port 8080
