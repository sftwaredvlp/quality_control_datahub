SHELL := /bin/bash

include .env

.PHONY: up down logs psql

up:
	docker compose build --pull --no-cache
	docker compose up -d --remove-orphans airflow-init
	docker compose up -d

logs:
	docker compose logs -f airflow

psql:
	PGPASSWORD=$${POSTGRES_PASSWORD} docker compose exec -e PGPASSWORD=$${POSTGRES_PASSWORD} postgres psql -U $${POSTGRES_USER} -d $${POSTGRES_DB}

down:
	docker compose down

clean:
	docker compose down -v --remove-orphans
