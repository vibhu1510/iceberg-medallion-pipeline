"""
dags/nyc_taxi_pipeline.py
NYC Taxi Medallion Pipeline — Apache Airflow DAG

Pipeline Stages:
  1. bronze_download_ingest     Download 3 months of NYC Taxi data + write Iceberg Bronze
  2. silver_transform_validate  Clean data + Great Expectations validation + write Silver
  3. dbt_run_gold               Build Gold layer models (fct_daily_trips, dim_payment_type, rpt_monthly_summary)
  4. dbt_test_gold              Run dbt schema tests + singular tests on Gold layer
  5. pipeline_success_notify    Log completion stats (extend with Slack/email in production)

Design Decisions:
  - schedule=None: manual trigger only — avoids confusion on first deploy
  - max_active_runs=1: prevents concurrent Iceberg writes (race conditions)
  - BashOperator for Spark tasks: PySpark runs in-process inside the container
  - All tasks are idempotent: safe to re-trigger individual failed tasks
  - execution_timeout=3h: Bronze download from NYC TLC can be slow on first run

Usage:
  docker compose exec airflow-webserver airflow dags trigger nyc_taxi_medallion_pipeline
  OR via Airflow UI: http://localhost:8080
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ── Constants ─────────────────────────────────────────────────────────────────
SCRIPTS_DIR = "/opt/airflow/scripts"
DBT_DIR = "/opt/airflow/dbt_project"
LAKEHOUSE_ROOT = "/opt/airflow/lakehouse"

# Environment variables passed explicitly to BashOperators.
# These override/extend the container environment for each task.
LAKEHOUSE_ENV = {
    "LAKEHOUSE_ROOT": LAKEHOUSE_ROOT,
    "IVY_CACHE": "/opt/airflow/ivy_cache",
    "GX_ROOT": "/opt/airflow/great_expectations",
    "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-amd64",
    "PYSPARK_PYTHON": "python3",
}

DBT_ENV = {
    **LAKEHOUSE_ENV,
    "SILVER_ICEBERG_PATH": f"{LAKEHOUSE_ROOT}/warehouse/silver/yellow_taxi_clean",
    "GOLD_OUTPUT_PATH": LAKEHOUSE_ROOT,
    "DBT_PROFILES_DIR": DBT_DIR,
}

# ── Default Task Arguments ────────────────────────────────────────────────────
default_args = {
    "owner": "lakehouse-demo",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    # Bronze download + Spark startup can take 15-20 min on first run
    "execution_timeout": timedelta(hours=3),
}

# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_taxi_medallion_pipeline",
    description=(
        "NYC Yellow Taxi: Bronze (Iceberg) → Silver (PySpark + GX) "
        "→ Gold (dbt-duckdb) Medallion Pipeline"
    ),
    schedule=None,             # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,         # Prevent concurrent writes to Iceberg tables
    default_args=default_args,
    tags=["lakehouse", "medallion", "nyc-taxi", "iceberg", "dbt"],
    doc_md="""
## NYC Taxi Medallion Pipeline

Ingests 3 months of NYC Yellow Taxi data (Jan–Mar 2024) through a
**Bronze → Silver → Gold** medallion architecture.

### Architecture
```
NYC TLC CloudFront (Parquet)
    ↓ [Task 1: bronze_download_ingest]
Bronze: local.bronze.yellow_taxi (Iceberg, Hadoop catalog)
    ↓ [Task 2: silver_transform_validate]
Silver: local.silver.yellow_taxi_clean (Iceberg, cleaned + GX validated)
    ↓ [Task 3: dbt_run_gold]
Gold: fct_daily_trips, dim_payment_type, rpt_monthly_summary (DuckDB)
    ↓ [Task 4: dbt_test_gold]
Quality Gate: dbt schema tests + singular assertion tests
    ↓ [Task 5: pipeline_success_notify]
Dashboard: Streamlit reads Gold via DuckDB at localhost:8501
```

### Trigger
```bash
# Via Airflow CLI
docker compose exec airflow-webserver airflow dags trigger nyc_taxi_medallion_pipeline

# Via Makefile
make trigger-pipeline
```

### Re-running Individual Tasks
All tasks are idempotent. Re-trigger any failed task independently via the
Airflow UI by clicking the task → "Clear" → "Confirm".
    """,
) as dag:

    # ── Task 1: Bronze Ingestion ───────────────────────────────────────────────
    # Downloads NYC Yellow Taxi Parquet files and appends to Iceberg Bronze table.
    # First run: downloads ~300MB total (3 × ~100MB).
    # Subsequent runs: skips download if files exist, re-ingests to Bronze.
    bronze_ingest = BashOperator(
        task_id="bronze_download_ingest",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python bronze_ingest.py --year 2024 --months 1 2 3"
        ),
        env=LAKEHOUSE_ENV,
        append_env=True,    # Merge with container OS environment (PATH, etc.)
        doc_md="""
**Bronze Layer Ingestion**

Downloads 3 months of NYC Yellow Taxi Parquet data from:
`https://d37ci6vzurychx.cloudfront.net/trip-data/`

Writes raw data to Iceberg table `local.bronze.yellow_taxi` with:
- Audit columns: `_ingested_at`, `_source_file`, `_year`, `_month`
- Partition by `(_year, _month)` for efficient downstream reads
- Explicit DDL schema (not inferred from DataFrame)

**Idempotency**: Download skips existing files. Iceberg APPEND adds records.
        """,
    )

    # ── Task 2: Silver Transformation + Great Expectations Validation ──────────
    # Reads Bronze Iceberg table, applies data quality rules, validates with GX,
    # and writes clean data to Silver Iceberg table.
    silver_transform = BashOperator(
        task_id="silver_transform_validate",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python silver_transform.py"
        ),
        env=LAKEHOUSE_ENV,
        append_env=True,
        doc_md="""
**Silver Layer Transformation + Validation**

Reads `local.bronze.yellow_taxi` and applies data quality rules:
- Remove NULL timestamps, negative fares, invalid passenger counts
- Remove temporal outliers (pre-2009 or future dates)
- Filter impossible trip durations (≤0 or >12 hours)

Enriches data with derived columns:
- `trip_duration_minutes`, `is_airport_trip`, `pickup_date`, `payment_type_desc`

Validates a 100k-row sample with Great Expectations (ephemeral context):
- Fare amount: 0.01 – 10,000 USD
- Trip duration: 0.01 – 720 minutes
- Payment type: valid codes 1–5
- Passenger count: 1–6 (99th percentile)

Writes to `local.silver.yellow_taxi_clean` using dynamic partition overwrite.

**Idempotency**: Overwrites only the partitions present in the input data.
        """,
    )

    # ── Task 3: dbt Run — Build Gold Layer ────────────────────────────────────
    # dbt-duckdb reads Silver Iceberg Parquet files via glob pattern and writes
    # Gold tables to dbt_catalog.duckdb (a file-based DuckDB database).
    dbt_run = BashOperator(
        task_id="dbt_run_gold",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --profiles-dir . --project-dir . --target prod --no-version-check"
        ),
        env=DBT_ENV,
        append_env=True,
        doc_md="""
**Gold Layer — dbt Build**

Runs all dbt models to produce the Gold layer:
- `stg_silver_yellow_taxi`  (VIEW) — staging layer over Silver Parquet
- `fct_daily_trips`          (TABLE) — daily aggregations
- `dim_payment_type`         (TABLE) — payment method dimension
- `rpt_monthly_summary`      (TABLE) — monthly KPIs for dashboard

**Engine**: dbt-duckdb reads Silver Iceberg Parquet directly via:
```sql
read_parquet('{silver_path}/data/**/*.parquet', hive_partitioning=true)
```
No Spark Thrift server required.

**Output**: All tables persisted in `lakehouse/dbt_catalog.duckdb`
        """,
    )

    # ── Task 4: dbt Test — Validate Gold Layer ────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test_gold",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --profiles-dir . --project-dir . --target prod --no-version-check"
        ),
        env=DBT_ENV,
        append_env=True,
        doc_md="""
**Gold Layer — dbt Tests**

Runs all dbt tests:
- **Schema tests**: `not_null`, `unique`, `accepted_values` on all Gold tables
- **Singular test**: `assert_positive_fare` — no negative revenue in fact table

If any test fails, this task fails and the pipeline is blocked.
The Streamlit dashboard will serve the last successful Gold layer data.
        """,
    )

    # ── Task 5: Pipeline Completion Notification ──────────────────────────────
    def log_pipeline_completion(**context) -> None:
        """
        Log final pipeline statistics. Extend this in production to send
        Slack alerts, update a data catalog, or trigger downstream pipelines.
        """
        import json
        from pathlib import Path

        lakehouse = Path(LAKEHOUSE_ROOT)
        catalog_path = lakehouse / "dbt_catalog.duckdb"

        print("=" * 60)
        print("NYC Taxi Medallion Pipeline — Completed Successfully")
        print("=" * 60)
        print(f"Execution date:  {context['ds']}")
        print(f"DAG run ID:      {context['run_id']}")
        print(f"Lakehouse root:  {LAKEHOUSE_ROOT}")

        # Check Gold catalog exists
        if catalog_path.exists():
            size_mb = catalog_path.stat().st_size / (1024 * 1024)
            print(f"Gold catalog:    {catalog_path} ({size_mb:.1f} MB)")
        else:
            print(f"Gold catalog:    NOT FOUND at {catalog_path}")

        # Check Iceberg warehouse
        bronze_dir = lakehouse / "warehouse" / "bronze"
        silver_dir = lakehouse / "warehouse" / "silver"
        if bronze_dir.exists():
            bronze_files = list(bronze_dir.rglob("*.parquet"))
            print(f"Bronze files:    {len(bronze_files)} Parquet files")
        if silver_dir.exists():
            silver_files = list(silver_dir.rglob("*.parquet"))
            print(f"Silver files:    {len(silver_files)} Parquet files")

        print("=" * 60)
        print("Dashboard available at: http://localhost:8501")
        print("Airflow UI at:          http://localhost:8080")

    pipeline_complete = PythonOperator(
        task_id="pipeline_success_notify",
        python_callable=log_pipeline_completion,
        trigger_rule=TriggerRule.ALL_SUCCESS,
        doc_md="""
**Pipeline Completion Notification**

Logs final stats about the completed pipeline run.
In production, extend this task to:
- Send Slack/email alerts via Airflow's notification hooks
- Update a data catalog (Amundsen, DataHub, etc.)
- Trigger a downstream consumer pipeline
        """,
    )

    # ── Task Dependencies (linear pipeline) ──────────────────────────────────
    # bronze → silver → dbt_run → dbt_test → notify
    bronze_ingest >> silver_transform >> dbt_run >> dbt_test >> pipeline_complete
