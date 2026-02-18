"""
scripts/spark_session.py
Shared SparkSession factory for the Lakehouse Demo.

Both bronze_ingest.py and silver_transform.py import this module.
All Iceberg and Spark tuning configuration lives here to ensure
Bronze and Silver layers use identical catalog settings.

Catalog design:
  - Catalog name:  'local'
  - Catalog type:  Hadoop FileSystem (no external metastore required)
  - Warehouse path: {LAKEHOUSE_ROOT}/warehouse/
  - Bronze table:  local.bronze.yellow_taxi
  - Silver table:  local.silver.yellow_taxi_clean

Iceberg JAR:
  - org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1
  - Downloaded on first run to IVY_CACHE (persisted as named Docker volume)
"""

import os
from pyspark.sql import SparkSession

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/opt/airflow/lakehouse")
IVY_CACHE = os.environ.get("IVY_CACHE", "/opt/airflow/ivy_cache")
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1"


def get_spark_session(app_name: str, shuffle_partitions: int = 4) -> SparkSession:
    """
    Return a configured SparkSession with Iceberg support.

    Parameters
    ----------
    app_name : str
        Displayed in Spark UI and logs.
    shuffle_partitions : int
        spark.sql.shuffle.partitions — keep low in local mode to avoid
        creating hundreds of tiny output files. Default 4 is suitable for
        NYC Taxi data on a laptop/container.

    Returns
    -------
    SparkSession
        Fully configured session with Iceberg Hadoop catalog at 'local'.
    """
    warehouse_path = f"file://{LAKEHOUSE_ROOT}/warehouse"

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        # ── Iceberg JAR ────────────────────────────────────────────────────
        # spark.jars.packages triggers Maven/Ivy resolution on startup.
        # JARs are cached at IVY_CACHE (persisted Docker volume).
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.jars.ivy", IVY_CACHE)
        # ── Iceberg Spark extensions ───────────────────────────────────────
        # Required for: CREATE TABLE USING iceberg, CALL procedures, etc.
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # ── Iceberg Hadoop catalog ─────────────────────────────────────────
        # 'local' is the catalog name used in all SQL: local.bronze.yellow_taxi
        # type=hadoop writes catalog metadata as JSON files alongside data.
        # No external Hive Metastore or REST catalog server required.
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", warehouse_path)
        # ── Performance tuning for local mode ─────────────────────────────
        # Keep shuffle partitions low — default 200 creates tiny files in
        # local mode and slows writes significantly.
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", "3g")
        .config("spark.driver.maxResultSize", "1g")
        # Adaptive Query Execution coalesces small partitions automatically
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
        # ── Parquet write settings ─────────────────────────────────────────
        .config("spark.sql.parquet.compression.codec", "snappy")
        # ── Iceberg write settings ─────────────────────────────────────────
        # Use Parquet as the Iceberg data file format (default, but explicit)
        .config("spark.sql.defaultCatalog", "local")
        .getOrCreate()
    )

    # Suppress noisy INFO logs — keep only WARNINGs in pipeline output
    spark.sparkContext.setLogLevel("WARN")
    return spark
