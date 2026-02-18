# Makefile — Lakehouse Architecture Demo
# Convenience targets for local development

.PHONY: setup build up down restart logs trigger-pipeline dbt-test clean-data help

## Default target: show help
.DEFAULT_GOAL := help

help:
	@echo ""
	@echo "NYC Taxi Lakehouse Demo — Available Commands"
	@echo "============================================="
	@echo ""
	@echo "  make setup            Generate .env from template, create directories"
	@echo "  make build            Build all Docker images (no-cache)"
	@echo "  make up               Start all services in the background"
	@echo "  make down             Stop all services and remove volumes"
	@echo "  make restart          Stop then start all services"
	@echo "  make logs             Follow all service logs"
	@echo "  make trigger-pipeline Trigger the Airflow pipeline manually"
	@echo "  make dbt-test         Run dbt tests locally (requires local Python venv)"
	@echo "  make clean-data       Delete all lakehouse data (reset to empty)"
	@echo ""
	@echo "Service URLs after 'make up':"
	@echo "  Airflow Webserver: http://localhost:8080  (admin/admin)"
	@echo "  Streamlit Dashboard: http://localhost:8501"
	@echo ""

## Copy .env.example → .env and create required directories
setup:
	@echo "Setting up project..."
	@cp -n .env.example .env 2>/dev/null || echo ".env already exists, skipping copy"
	@mkdir -p lakehouse/raw/yellow_taxi
	@mkdir -p lakehouse/warehouse
	@mkdir -p lakehouse/gold
	@mkdir -p logs/airflow
	@mkdir -p ci/fixtures/silver/data
	@mkdir -p ci/fixtures/gold
	@echo ""
	@echo "Done! Next steps:"
	@echo "  1. Edit .env — set AIRFLOW_FERNET_KEY and AIRFLOW_SECRET_KEY"
	@echo "     Fernet key: python3 -c \"from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())\""
	@echo "     Secret key: python3 -c \"import secrets; print(secrets.token_hex(32))\""
	@echo "  2. Set your UID in .env: echo \"AIRFLOW_UID=\$$(id -u)\" >> .env"
	@echo "  3. Run: make build && make up"

## Build Docker images (forces re-download of all layers)
build:
	docker compose build --no-cache

## Start all services in detached mode
up:
	docker compose up -d
	@echo ""
	@echo "Services starting... wait ~2 minutes for Airflow to initialize."
	@echo "Check status: docker compose ps"
	@echo "Follow logs:  make logs"

## Stop all services, remove containers + networks + volumes
down:
	docker compose down -v
	@echo "All services stopped and volumes removed."

## Restart: stop then start
restart: down up

## Stream logs from all containers
logs:
	docker compose logs -f

## Trigger the Airflow medallion pipeline via CLI
trigger-pipeline:
	@echo "Triggering nyc_taxi_medallion_pipeline..."
	docker compose exec airflow-webserver \
	  airflow dags trigger nyc_taxi_medallion_pipeline
	@echo "Pipeline triggered. Monitor at http://localhost:8080"

## Run dbt tests against local fixture data (no Docker needed)
## Requires: pip install dbt-core dbt-duckdb duckdb (in a local venv)
dbt-test:
	@echo "Running dbt tests against CI fixture data..."
	@mkdir -p ci/fixtures/silver/data ci/fixtures/gold
	@python3 -c "\
import pandas as pd; \
data = { \
    'vendor_id': [1, 2, 1], \
    'tpep_pickup_datetime': pd.to_datetime(['2024-01-15 08:00', '2024-01-15 09:00', '2024-02-01 08:00']), \
    'tpep_dropoff_datetime': pd.to_datetime(['2024-01-15 08:20', '2024-01-15 09:35', '2024-02-01 08:25']), \
    'passenger_count': [1, 2, 1], 'trip_distance': [1.5, 3.2, 2.3], \
    'rate_code_id': [1, 1, 1], 'pickup_location_id': [161, 237, 48], \
    'dropoff_location_id': [237, 161, 161], 'payment_type': [1, 2, 1], \
    'payment_type_desc': ['Credit card', 'Cash', 'Credit card'], \
    'fare_amount': [9.0, 15.5, 10.0], 'extra': [0.5, 0.5, 0.5], \
    'mta_tax': [0.5, 0.5, 0.5], 'tip_amount': [2.0, 0.0, 1.5], \
    'tolls_amount': [0.0, 0.0, 0.0], 'improvement_surcharge': [0.3, 0.3, 0.3], \
    'total_amount': [12.3, 16.8, 12.8], 'congestion_surcharge': [2.5, 2.5, 2.5], \
    'Airport_fee': [0.0, 0.0, 0.0], 'trip_duration_minutes': [20.0, 35.0, 25.0], \
    'is_airport_trip': [False, False, False], \
    'pickup_date': pd.to_datetime(['2024-01-15', '2024-01-15', '2024-02-01']).date, \
    'pickup_hour': [8, 9, 8], '_year': [2024, 2024, 2024], '_month': [1, 1, 2], \
    '_ingested_at': pd.Timestamp.now(), '_source_file': ['fixture.parquet']*3, \
    '_transformed_at': pd.Timestamp.now() \
}; \
pd.DataFrame(data).to_parquet('ci/fixtures/silver/data/fixture.parquet', index=False); \
print('CI fixture generated')"
	cd dbt_project && \
	  SILVER_ICEBERG_PATH=../ci/fixtures/silver \
	  GOLD_OUTPUT_PATH=../ci/fixtures/gold \
	  dbt run --profiles-dir . --target dev && \
	  dbt test --profiles-dir . --target dev

## Delete all lakehouse data (raw files, Iceberg warehouse, Gold output)
clean-data:
	@echo "Clearing all lakehouse data..."
	@rm -rf lakehouse/raw/yellow_taxi/*
	@rm -rf lakehouse/warehouse/*
	@rm -rf lakehouse/gold/*
	@rm -f lakehouse/dbt_catalog.duckdb
	@echo "Lakehouse data cleared. Re-trigger the pipeline to rebuild."
