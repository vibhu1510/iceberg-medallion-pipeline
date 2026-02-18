"""
scripts/bronze_ingest.py
Bronze Layer — NYC Yellow Taxi Ingestion

Responsibilities:
  1. Download Yellow Taxi Parquet files from NYC TLC CloudFront (idempotent)
  2. Write raw data to Iceberg table: local.bronze.yellow_taxi
  3. Add Bronze audit columns: _ingested_at, _source_file, _year, _month
  4. Partition by (_year, _month) for efficient downstream queries

Design principles:
  - Idempotent: safe to re-run. Download skips existing files.
    Iceberg APPEND adds new records; run with the same months twice
    will duplicate data — in production, use MERGE or partition overwrite.
  - Explicit DDL: table schema is declared upfront (not inferred from data)
    to catch schema drift between months.
  - Minimal transformation: Bronze is raw. Only audit columns are added.

Usage:
  python bronze_ingest.py --year 2024 --months 1 2 3
"""

import argparse
import logging
import os
import sys
from pathlib import Path

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Add scripts directory to path so spark_session can be imported
sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("bronze_ingest")

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/opt/airflow/lakehouse")
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# NYC Taxi data schema as of 2024 — declared explicitly to detect schema drift
BRONZE_DDL = """
CREATE TABLE IF NOT EXISTS local.bronze.yellow_taxi (
    VendorID              INT,
    tpep_pickup_datetime  TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count       DOUBLE,
    trip_distance         DOUBLE,
    RatecodeID            DOUBLE,
    store_and_fwd_flag    STRING,
    PULocationID          INT,
    DOLocationID          INT,
    payment_type          BIGINT,
    fare_amount           DOUBLE,
    extra                 DOUBLE,
    mta_tax               DOUBLE,
    tip_amount            DOUBLE,
    tolls_amount          DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount          DOUBLE,
    congestion_surcharge  DOUBLE,
    Airport_fee           DOUBLE,
    -- Bronze audit columns (added during ingestion)
    _ingested_at          TIMESTAMP,
    _source_file          STRING,
    _year                 INT,
    _month                INT
)
USING iceberg
PARTITIONED BY (_year, _month)
TBLPROPERTIES (
    'write.format.default'                  = 'parquet',
    'write.parquet.compression-codec'       = 'snappy',
    'history.expire.min-snapshots-to-keep'  = '3',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max'  = '10'
)
"""


def download_parquet(year: int, month: int, raw_dir: Path) -> Path:
    """
    Download a single month's Yellow Taxi Parquet file from NYC TLC.

    Source: https://d37ci6vzurychx.cloudfront.net/trip-data/
    Files are ~30-100MB each depending on month.

    Returns the local path. Skips download if file already exists.
    """
    filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
    local_path = raw_dir / f"year={year}" / filename
    local_path.parent.mkdir(parents=True, exist_ok=True)

    if local_path.exists():
        size_mb = local_path.stat().st_size / (1024 * 1024)
        logger.info(f"Already exists ({size_mb:.1f} MB): {local_path.name}")
        return local_path

    url = f"{BASE_URL}/{filename}"
    logger.info(f"Downloading: {url}")

    try:
        response = requests.get(url, stream=True, timeout=300)
        response.raise_for_status()
    except requests.HTTPError as e:
        logger.error(f"HTTP error downloading {filename}: {e}")
        raise
    except requests.Timeout:
        logger.error(f"Timeout downloading {filename}. Try again or check connectivity.")
        raise

    with open(local_path, "wb") as f:
        downloaded_bytes = 0
        for chunk in response.iter_content(chunk_size=65536):
            f.write(chunk)
            downloaded_bytes += len(chunk)

    size_mb = downloaded_bytes / (1024 * 1024)
    logger.info(f"Downloaded {filename}: {size_mb:.1f} MB")
    return local_path


def create_bronze_table(spark: SparkSession) -> None:
    """Create the Bronze Iceberg table with explicit DDL (idempotent)."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bronze")
    # Inline comment syntax not supported in Spark SQL — remove comment lines
    ddl = "\n".join(
        line for line in BRONZE_DDL.strip().splitlines()
        if not line.strip().startswith("--")
    )
    spark.sql(ddl)
    logger.info("Bronze table created or already exists: local.bronze.yellow_taxi")


def ingest_month_to_bronze(
    spark: SparkSession,
    parquet_path: str,
    year: int,
    month: int,
) -> int:
    """
    Read one month's Parquet file and APPEND to the Bronze Iceberg table.

    Adds audit columns:
      _ingested_at  — current timestamp (when this job ran)
      _source_file  — original filename for data lineage
      _year, _month — partition columns

    Returns the number of records written in this batch.
    """
    logger.info(f"Reading: {parquet_path}")
    df = spark.read.parquet(parquet_path)

    record_count = df.count()
    logger.info(f"Records in source file: {record_count:,}")

    # Add Bronze audit columns
    df = (
        df
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_year", F.lit(year).cast("int"))
        .withColumn("_month", F.lit(month).cast("int"))
    )

    # Select only columns that match the Bronze table schema
    # This handles minor schema variations between months gracefully
    bronze_columns = [
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
        "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra",
        "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
        "total_amount", "congestion_surcharge", "Airport_fee",
        "_ingested_at", "_source_file", "_year", "_month",
    ]
    # Keep only columns that exist in both the DataFrame and the schema list
    available = set(df.columns)
    select_cols = [c for c in bronze_columns if c in available]
    df = df.select(select_cols)

    # APPEND to Bronze table (Bronze = immutable raw record of ingestion)
    (
        df.writeTo("local.bronze.yellow_taxi")
        .option("check-ordering", "false")
        .append()
    )

    logger.info(f"Appended {record_count:,} records for {year}-{month:02d}")
    return record_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Bronze Layer: Download NYC Taxi data and write to Iceberg"
    )
    parser.add_argument("--year", type=int, default=2024, help="Data year (e.g. 2024)")
    parser.add_argument(
        "--months",
        type=int,
        nargs="+",
        default=[1, 2, 3],
        help="Months to ingest (e.g. --months 1 2 3)",
    )
    args = parser.parse_args()

    raw_dir = Path(LAKEHOUSE_ROOT) / "raw" / "yellow_taxi"
    spark = get_spark_session("bronze_ingest", shuffle_partitions=4)

    try:
        create_bronze_table(spark)

        total_records = 0
        for month in args.months:
            logger.info(f"─── Processing {args.year}-{month:02d} ───")
            parquet_path = download_parquet(args.year, month, raw_dir)
            count = ingest_month_to_bronze(spark, str(parquet_path), args.year, month)
            total_records += count

        # Log final table stats
        bronze_count = spark.table("local.bronze.yellow_taxi").count()
        logger.info(f"Bronze ingestion complete.")
        logger.info(f"Records written this run: {total_records:,}")
        logger.info(f"Total records in Bronze table: {bronze_count:,}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
