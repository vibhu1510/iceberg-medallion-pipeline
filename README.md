# NYC Taxi Lakehouse — Medallion Architecture Demo

A production-realistic data engineering portfolio project demonstrating the **Medallion Architecture** (Bronze → Silver → Gold) using Apache Iceberg, PySpark, dbt, and Apache Airflow on a local filesystem — no cloud required.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    NYC TLC Open Data                            │
│              (Yellow Taxi Parquet, Jan–Mar 2024)                │
└─────────────────────────┬───────────────────────────────────────┘
                          │ HTTP download (~300MB)
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER                                 │
│  PySpark 3.5 + Apache Iceberg 1.8 (Hadoop catalog)             │
│  Table: local.bronze.yellow_taxi                                │
│  • Raw data with audit columns (_ingested_at, _source_file)     │
│  • Partitioned by (_year, _month)                               │
│  • Iceberg snapshots for time-travel                            │
└─────────────────────────┬───────────────────────────────────────┘
                          │ PySpark transformation
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SILVER LAYER                                 │
│  PySpark + Great Expectations validation                        │
│  Table: local.silver.yellow_taxi_clean                          │
│  • Nulls removed, outliers filtered, types normalized           │
│  • Derived: trip_duration_minutes, is_airport_trip, etc.        │
│  • GX validates 7 expectations before write                     │
│  • Dynamic partition overwrite (idempotent re-runs)             │
└─────────────────────────┬───────────────────────────────────────┘
                          │ DuckDB reads Silver Parquet via glob
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    GOLD LAYER                                   │
│  dbt-duckdb (no Spark Thrift server needed)                     │
│  Tables: fct_daily_trips, dim_payment_type, rpt_monthly_summary │
│  • Business-level aggregations ready for BI consumption         │
│  • dbt schema tests + singular assertions                       │
└─────────────────────────┬───────────────────────────────────────┘
                          │ DuckDB in-process
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    DASHBOARD                                    │
│  Streamlit + Plotly (http://localhost:8501)                     │
│  • KPIs: total trips, revenue, avg fare, avg distance           │
│  • Monthly revenue bar chart + daily volume line chart          │
│  • Payment method breakdown (donut chart + table)               │
└─────────────────────────────────────────────────────────────────┘

                    Orchestration: Apache Airflow 2.10
                    CI/CD: GitHub Actions (dbt tests on push)
```

## Tech Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| Storage format | Apache Iceberg | 1.8.1 |
| Processing engine | PySpark (local mode) | 3.5.3 |
| Transformation | dbt-duckdb | 1.9.6 |
| Query engine | DuckDB | 1.1.3 |
| Data quality | Great Expectations | 1.3.x |
| Orchestration | Apache Airflow | 2.10.3 |
| Dashboard | Streamlit + Plotly | 1.40.2 |
| Containerization | Docker Compose | v2 |
| CI/CD | GitHub Actions | — |
| Language | Python | 3.11 |
| Java (for PySpark) | OpenJDK | 17 |

## Project Structure

```
.
├── .env.example                  # Environment template — copy to .env
├── .gitignore
├── .github/workflows/
│   └── dbt_ci.yml                # CI: dbt compile + test on push
├── Makefile                      # Developer convenience targets
├── README.md
│
├── docker/
│   ├── airflow/Dockerfile        # Custom Airflow image (Java 17 + PySpark + dbt + GX)
│   └── streamlit/Dockerfile      # Lightweight Streamlit image
├── docker-compose.yml            # All services: postgres, airflow, streamlit
│
├── scripts/
│   ├── spark_session.py          # Shared SparkSession factory (Iceberg config)
│   ├── bronze_ingest.py          # Bronze: download + write Iceberg table
│   └── silver_transform.py       # Silver: clean + GX validate + write Iceberg
│
├── dags/
│   └── nyc_taxi_pipeline.py      # Airflow DAG (5 tasks, manual trigger)
│
├── dbt_project/
│   ├── dbt_project.yml           # dbt project configuration
│   ├── profiles.yml              # dbt-duckdb profile (dev=:memory:, prod=file)
│   ├── requirements.txt          # dbt-core + dbt-duckdb + duckdb
│   ├── models/
│   │   ├── sources.yml           # Silver Parquet glob as dbt source
│   │   ├── staging/
│   │   │   └── stg_silver_yellow_taxi.sql  # VIEW over Silver Parquet
│   │   └── marts/
│   │       ├── fct_daily_trips.sql         # Daily aggregations
│   │       ├── dim_payment_type.sql        # Payment dimension
│   │       └── rpt_monthly_summary.sql     # Monthly KPIs
│   └── tests/
│       ├── schema.yml            # Column-level dbt tests
│       └── generic/
│           └── assert_positive_fare.sql    # Singular test
│
├── great_expectations/
│   └── great_expectations.yml    # GX persistent context config
│
├── streamlit_app/
│   ├── app.py                    # Single-page dashboard
│   └── requirements.txt
│
├── lakehouse/                    # GITIGNORED — generated at runtime
│   ├── raw/yellow_taxi/          # Downloaded Parquet files
│   ├── warehouse/                # Iceberg Hadoop catalog
│   │   ├── bronze/yellow_taxi/   # Bronze Iceberg table
│   │   └── silver/yellow_taxi_clean/  # Silver Iceberg table
│   └── dbt_catalog.duckdb        # Gold layer (written by dbt prod)
│
└── ci/
    └── fixtures/silver/data/     # GITIGNORED — generated by CI workflow
        └── fixture.parquet       # Small mock Silver data for CI tests
```

## Quick Start

### Prerequisites

- **Docker Desktop** 4.x+ with at least 8GB RAM allocated (Settings → Resources)
- **macOS** (Apple Silicon supported via Rosetta 2) or Linux
- **10GB free disk space** (NYC Taxi data + Docker images)
- Python 3.11+ (optional — only needed for `make dbt-test` locally)

### 1. Clone and Configure

```bash
git clone <your-repo-url>
cd <repo-directory>

# Copy environment template and create directories
make setup

# Generate Fernet key (REQUIRED — Airflow will fail to start without it)
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Generate Secret key
python3 -c "import secrets; print(secrets.token_hex(32))"

# Edit .env — paste the generated keys
nano .env  # or vim, code, etc.
```

Edit `.env` and fill in:
```bash
AIRFLOW_FERNET_KEY=<paste-fernet-key-here>
AIRFLOW_SECRET_KEY=<paste-secret-key-here>

# Set your user ID to avoid volume permission issues on macOS
AIRFLOW_UID=501   # Run `id -u` to get your UID
```

### 2. Build Docker Images

```bash
make build
# This takes 5-10 minutes on first run (downloads Airflow image + Python packages)
# The Airflow image also pre-downloads Iceberg JARs into the image layer
```

### 3. Start All Services

```bash
make up

# Follow initialization logs (wait for "Airflow initialization complete")
make logs
```

### 4. Access Service UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow Webserver | http://localhost:8080 | admin / admin |
| Streamlit Dashboard | http://localhost:8501 | no auth |
| PostgreSQL | localhost:5432 | see .env |

### 5. Trigger the Pipeline

**Via Airflow UI:**
1. Open http://localhost:8080
2. Log in with `admin` / `admin`
3. Find `nyc_taxi_medallion_pipeline` in the DAG list
4. Click the **Toggle** to unpause it
5. Click the **▶ Trigger DAG** button (play icon)

**Via CLI:**
```bash
make trigger-pipeline
```

### 6. Monitor Pipeline Progress

The DAG has 5 tasks — monitor in the Airflow UI Graph or Grid view:

```
bronze_download_ingest     (~10-15 min — downloads 3 Parquet files)
        ↓
silver_transform_validate  (~5-10 min — PySpark cleaning + GX validation)
        ↓
dbt_run_gold               (~1-2 min — dbt builds Gold models)
        ↓
dbt_test_gold              (~30 sec — runs dbt schema and singular tests)
        ↓
pipeline_success_notify    (~5 sec — logs completion stats)
```

**Total first run time: ~20-30 minutes** (dominated by Parquet download + Spark JVM startup)

### 7. View the Dashboard

After the pipeline completes, open http://localhost:8501 — the Streamlit dashboard reads from the Gold catalog and shows:
- KPI cards (total trips, revenue, avg fare)
- Monthly revenue bar chart
- Daily trip volume line chart
- Payment method donut chart + breakdown table

Click **Refresh Data** in the sidebar to reload after a new pipeline run.

## Development

### Run dbt Tests Locally (No Docker)

```bash
# Install dependencies in a local virtual environment
python3 -m venv venv && source venv/bin/activate
pip install -r dbt_project/requirements.txt

# Generate CI fixture data + run dbt
make dbt-test
```

### Reset the Lakehouse

```bash
# Delete all generated data (Iceberg tables, Gold catalog, raw Parquet)
make clean-data

# Then re-trigger the pipeline to rebuild from scratch
make trigger-pipeline
```

### Explore Iceberg Tables via PySpark

```bash
# Open a PySpark shell inside the Airflow container
docker compose exec airflow-scheduler bash
cd /opt/airflow/scripts
python3 -c "
from spark_session import get_spark_session
spark = get_spark_session('explore')

# List tables
spark.sql('SHOW NAMESPACES IN local').show()
spark.sql('SHOW TABLES IN local.bronze').show()
spark.sql('SHOW TABLES IN local.silver').show()

# Query Bronze
spark.sql('SELECT COUNT(*) FROM local.bronze.yellow_taxi').show()

# Query Silver
spark.sql('SELECT _year, _month, COUNT(*) FROM local.silver.yellow_taxi_clean GROUP BY 1,2').show()

# Iceberg time travel
spark.sql(\"SELECT * FROM local.bronze.yellow_taxi TIMESTAMP AS OF '2024-01-01'\").show()

# View Iceberg snapshots
spark.sql('SELECT snapshot_id, committed_at, operation FROM local.bronze.yellow_taxi.snapshots').show()
"
```

### Query Gold Layer via DuckDB CLI

```bash
# From the Streamlit container or locally with duckdb installed
docker compose exec streamlit python3 -c "
import duckdb
conn = duckdb.connect('/data/lakehouse/dbt_catalog.duckdb', read_only=True)
print(conn.execute('SHOW TABLES').df())
print(conn.execute('SELECT * FROM rpt_monthly_summary').df().to_string())
"
```

## CI/CD

Every push to `main` or `develop` that touches `dbt_project/` triggers the GitHub Actions workflow:

1. **Generate CI fixture Parquet** — creates small mock Silver data
2. **dbt debug** — verifies connection and project config
3. **dbt compile** — syntax checks all models
4. **dbt run** — builds Gold models against fixture data
5. **dbt test** — runs schema tests + singular assertions

The CI uses an **in-memory DuckDB** target (`dev` profile) — no database service containers or Docker required in CI.

## Data Quality

### Bronze Layer
- Raw data preserved as-is (no transformations)
- Audit columns added: `_ingested_at`, `_source_file`
- Explicit DDL schema to detect inter-month schema drift

### Silver Layer — Great Expectations
The `silver_transform.py` script validates a 100k-row sample using GX 1.x ephemeral context:

| Expectation | Rule |
|-------------|------|
| Column exists | `vendor_id`, `fare_amount`, `trip_duration_minutes` |
| Not null | `tpep_pickup_datetime`, `fare_amount`, `total_amount` |
| Fare range | 0.01 – $10,000 |
| Duration range | 0.01 – 720 minutes |
| Payment type | Values in [1, 2, 3, 4, 5] |
| Passenger count | 1–6 (99th percentile) |
| Row count | > 1,000 rows |

### Gold Layer — dbt Tests

| Model | Tests |
|-------|-------|
| `fct_daily_trips` | `unique + not_null` on `pickup_date`; `not_null` on metrics |
| `rpt_monthly_summary` | `unique + not_null` on `month_start` |
| `dim_payment_type` | `unique + not_null` on `payment_type` |
| Singular test | `assert_positive_fare.sql` — no negative revenue rows |

## Troubleshooting

### Airflow fails to start ("Fernet key is required")
```bash
# Generate and add Fernet key to .env
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
echo "AIRFLOW_FERNET_KEY=<your-key>" >> .env
docker compose restart airflow-webserver airflow-scheduler
```

### PySpark fails with Java errors
```bash
# Verify Java is accessible inside the container
docker compose exec airflow-scheduler java -version
# Should print: openjdk version "17.x.x"

# If missing, rebuild the image
docker compose build --no-cache airflow-webserver
```

### Iceberg JARs downloading on every run (slow start)
The `ivy_cache` Docker volume persists JARs across container restarts. If the volume was deleted (`docker compose down -v`), JARs will re-download on the next Spark run (~80MB, ~2 min). This is expected.

### Volume permission errors on macOS
```bash
# Set your user ID in .env (run id -u to find yours)
echo "AIRFLOW_UID=$(id -u)" >> .env
docker compose down && docker compose up -d
```

### Apple Silicon (M1/M2/M3) performance
The `docker-compose.yml` uses `linux/amd64` emulation via Rosetta 2 by default (commented out — uncomment the `platform` line if needed). For native ARM64 performance, remove the `platform: linux/amd64` override. Most images support ARM64 natively.

### dbt cannot find Silver data ("0 rows read")
The Silver Iceberg Parquet path must exist. Verify:
```bash
ls -la lakehouse/warehouse/silver/yellow_taxi_clean/data/
# Should show directories like _year=2024/_month=1/
```
If empty, the Silver pipeline task didn't complete successfully. Check the Airflow task logs.

## Key Design Decisions

### Why Hadoop FileSystem catalog (not REST)?
The Hadoop catalog stores Iceberg metadata as JSON files alongside the data — no external metastore, REST server, or database needed. Perfect for local development and demos.

### Why dbt-duckdb (not dbt-spark)?
dbt-spark requires a running Spark Thrift server, adding complexity. dbt-duckdb reads Parquet files natively via `read_parquet()` — no server needed. DuckDB is significantly faster than Spark for single-machine aggregations at this data scale.

### Why BashOperator (not SparkSubmitOperator)?
`SparkSubmitOperator` requires `spark-submit` binary in PATH and Hadoop JAR configuration. `BashOperator` running `python script.py` uses PySpark's in-process mode — simpler, more portable, and appropriate for local/container deployments.

### Why schedule=None?
A monthly schedule would trigger historical backfill runs or show "no data" confusion on first deploy. Manual trigger is clearer for a demo/portfolio project.

## License

MIT — see LICENSE file.

---

*Built as a data engineering portfolio project demonstrating production patterns with open-source tools.*
