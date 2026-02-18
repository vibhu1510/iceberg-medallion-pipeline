# docker/airflow/Dockerfile
# Custom Apache Airflow image for the Lakehouse Demo
#
# Adds on top of the official Airflow 2.10.3 (Python 3.11) image:
#   - Java 17 (OpenJDK) — required for PySpark local mode
#   - PySpark 3.5.3       — runs Spark in-process (no separate Spark cluster)
#   - dbt-core + dbt-duckdb — transforms Silver → Gold without a Spark Thrift server
#   - Great Expectations 1.3.x — validates Silver data quality before writing
#   - Iceberg JAR pre-warm — bakes Ivy cache into image to avoid 2-min download on first run

FROM apache/airflow:2.10.3-python3.11

# ─── System packages (requires root) ──────────────────────────────────────────
USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    wget \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Java 17 home — must be set before any PySpark invocation
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Create working directories with correct ownership for the airflow user
RUN mkdir -p \
    /opt/airflow/lakehouse/raw \
    /opt/airflow/lakehouse/warehouse \
    /opt/airflow/lakehouse/gold \
    /opt/airflow/scripts \
    /opt/airflow/dbt_project \
    /opt/airflow/great_expectations \
    /opt/airflow/ivy_cache \
    && chown -R airflow:root \
        /opt/airflow/lakehouse \
        /opt/airflow/scripts \
        /opt/airflow/dbt_project \
        /opt/airflow/great_expectations \
        /opt/airflow/ivy_cache

# ─── Python packages (runs as airflow user) ───────────────────────────────────
USER airflow

# Pin all versions for reproducibility.
# Install in one RUN layer to minimize image size.
RUN pip install --no-cache-dir \
    # PySpark bundles its own Spark binary — no separate Spark install needed
    pyspark==3.5.3 \
    # dbt ecosystem — uses DuckDB as query engine (reads Parquet, no Spark Thrift needed)
    dbt-core==1.9.0 \
    dbt-duckdb==1.9.6 \
    duckdb==1.1.3 \
    # Data quality validation
    great-expectations==1.3.10 \
    # HTTP client for downloading NYC Taxi Parquet files
    requests==2.32.3 \
    # Data manipulation and Parquet I/O
    pyarrow==17.0.0 \
    pandas==2.2.3 \
    numpy==2.1.3

# ─── Ivy cache pre-warm ───────────────────────────────────────────────────────
# Download the Iceberg JARs at image build time so the first pipeline run
# doesn't wait 2+ minutes for Maven Central downloads.
# The ivy_cache directory is mounted as a named volume at runtime — the JARs
# baked in here will be overridden by the volume if it already has content,
# but the pre-warm still helps on fresh first-time setups.
#
# The `|| true` prevents build failure in air-gapped CI environments.
RUN python3 -c "
import os
os.makedirs('/opt/airflow/ivy_cache', exist_ok=True)
try:
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder
        .appName('iceberg-jar-warmup')
        .master('local[1]')
        .config('spark.jars.packages', 'org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1')
        .config('spark.jars.ivy', '/opt/airflow/ivy_cache')
        .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
        .config('spark.driver.memory', '512m')
        .getOrCreate()
    )
    spark.stop()
    print('SUCCESS: Iceberg JARs downloaded to /opt/airflow/ivy_cache')
except Exception as e:
    print(f'WARN: Ivy pre-warm skipped: {e}')
" || true

WORKDIR /opt/airflow
