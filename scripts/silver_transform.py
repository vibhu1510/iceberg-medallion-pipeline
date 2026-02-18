"""
scripts/silver_transform.py
Silver Layer — Clean, Validate, and Write NYC Taxi Data

Responsibilities:
  1. Read from Bronze Iceberg table (local.bronze.yellow_taxi)
  2. Apply data quality rules (remove nulls, outliers, bad values)
  3. Enrich data (add derived columns: trip_duration, is_airport_trip, etc.)
  4. Validate a sample with Great Expectations (ephemeral context, no files written)
  5. Write clean data to Silver Iceberg table (local.silver.yellow_taxi_clean)
     using dynamic partition overwrite (idempotent re-runs)

Data Quality Rules Applied:
  - Remove NULL pickup/dropoff timestamps
  - Remove fare_amount <= 0 (invalid charges, refunds)
  - Remove negative trip_distance
  - Remove passenger_count <= 0 or NULL
  - Remove negative tip/tolls amounts
  - Remove total_amount <= 0
  - Remove dates before 2009 or in the future (data entry errors)
  - Remove trips with duration <= 0 or > 12 hours (720 minutes)

Silver enrichment columns added:
  - trip_duration_minutes  (float)
  - is_airport_trip        (boolean — pickup or dropoff at JFK/LGA/EWR)
  - pickup_date            (date — for partitioning and daily aggregations)
  - pickup_hour            (int — for hourly analysis)
  - payment_type_desc      (string — human-readable payment method)
  - Column renames to snake_case (VendorID → vendor_id, etc.)
"""

import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType

# Add scripts directory to path so spark_session can be imported
sys.path.insert(0, str(Path(__file__).parent))
from spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("silver_transform")

LAKEHOUSE_ROOT = os.environ.get("LAKEHOUSE_ROOT", "/opt/airflow/lakehouse")

# NYC TLC airport Location IDs
# 1 = Newark Liberty (EWR), 132 = JFK, 138 = LaGuardia (LGA)
AIRPORT_LOCATION_IDS = [1, 132, 138]

SILVER_DDL = """
CREATE TABLE IF NOT EXISTS local.silver.yellow_taxi_clean (
    vendor_id               INT,
    tpep_pickup_datetime    TIMESTAMP,
    tpep_dropoff_datetime   TIMESTAMP,
    passenger_count         INT,
    trip_distance           DOUBLE,
    rate_code_id            INT,
    store_and_fwd_flag      STRING,
    pickup_location_id      INT,
    dropoff_location_id     INT,
    payment_type            INT,
    payment_type_desc       STRING,
    fare_amount             DOUBLE,
    extra                   DOUBLE,
    mta_tax                 DOUBLE,
    tip_amount              DOUBLE,
    tolls_amount            DOUBLE,
    improvement_surcharge   DOUBLE,
    total_amount            DOUBLE,
    congestion_surcharge    DOUBLE,
    Airport_fee             DOUBLE,
    trip_duration_minutes   DOUBLE,
    is_airport_trip         BOOLEAN,
    pickup_date             DATE,
    pickup_hour             INT,
    _ingested_at            TIMESTAMP,
    _source_file            STRING,
    _year                   INT,
    _month                  INT,
    _transformed_at         TIMESTAMP
)
USING iceberg
PARTITIONED BY (_year, _month)
TBLPROPERTIES (
    'write.format.default'                       = 'parquet',
    'write.parquet.compression-codec'            = 'snappy',
    'write.distribution-mode'                    = 'hash',
    'history.expire.min-snapshots-to-keep'       = '3',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max'       = '10'
)
"""


def clean_bronze_data(spark: SparkSession):
    """
    Read from Bronze and apply all data quality transformations.

    Returns a cleaned Spark DataFrame ready for Silver.
    No data is written to disk here — caller handles the write.
    """
    logger.info("Reading from local.bronze.yellow_taxi...")
    df = spark.table("local.bronze.yellow_taxi")

    bronze_count = df.count()
    logger.info(f"Bronze record count: {bronze_count:,}")

    # ── Step 1: Filter rows with critical nulls ────────────────────────────
    df = df.filter(
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & F.col("fare_amount").isNotNull()
        & F.col("total_amount").isNotNull()
        & F.col("passenger_count").isNotNull()
    )

    # ── Step 2: Apply business validity rules ──────────────────────────────
    df = df.filter(
        (F.col("fare_amount") > 0)
        & (F.col("trip_distance") >= 0)
        & (F.col("passenger_count") > 0)
        & (F.col("tip_amount") >= 0)
        & (F.col("tolls_amount") >= 0)
        & (F.col("total_amount") > 0)
    )

    # ── Step 3: Filter temporal outliers ──────────────────────────────────
    # NYC yellow cabs started operating in 2009 (TLC data goes back to 2009-01)
    # Future dates indicate data entry errors (year=2077, etc.)
    df = df.filter(
        (F.col("tpep_pickup_datetime") >= F.lit("2009-01-01").cast("timestamp"))
        & (F.col("tpep_pickup_datetime") <= F.current_timestamp())
        & (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    )

    # ── Step 4: Rename columns to snake_case ───────────────────────────────
    df = (
        df
        .withColumnRenamed("VendorID", "vendor_id")
        .withColumnRenamed("RatecodeID", "rate_code_id")
        .withColumnRenamed("PULocationID", "pickup_location_id")
        .withColumnRenamed("DOLocationID", "dropoff_location_id")
    )

    # ── Step 5: Cast columns to correct Silver types ───────────────────────
    df = (
        df
        .withColumn("vendor_id", F.col("vendor_id").cast(IntegerType()))
        .withColumn("rate_code_id", F.col("rate_code_id").cast(IntegerType()))
        .withColumn("payment_type", F.col("payment_type").cast(IntegerType()))
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
        .withColumn("pickup_location_id", F.col("pickup_location_id").cast(IntegerType()))
        .withColumn("dropoff_location_id", F.col("dropoff_location_id").cast(IntegerType()))
        .withColumn("trip_distance", F.col("trip_distance").cast(DoubleType()))
        .withColumn("fare_amount", F.col("fare_amount").cast(DoubleType()))
        .withColumn("total_amount", F.col("total_amount").cast(DoubleType()))
    )

    # ── Step 6: Derive enrichment columns ─────────────────────────────────
    df = (
        df
        .withColumn(
            "trip_duration_minutes",
            (
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime")
            ).cast(DoubleType()) / 60.0,
        )
        .withColumn(
            "is_airport_trip",
            (
                F.col("pickup_location_id").isin(AIRPORT_LOCATION_IDS)
                | F.col("dropoff_location_id").isin(AIRPORT_LOCATION_IDS)
            ).cast(BooleanType()),
        )
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime").cast(IntegerType()))
        .withColumn(
            "payment_type_desc",
            F.when(F.col("payment_type") == 1, "Credit card")
             .when(F.col("payment_type") == 2, "Cash")
             .when(F.col("payment_type") == 3, "No charge")
             .when(F.col("payment_type") == 4, "Dispute")
             .when(F.col("payment_type") == 5, "Unknown")
             .otherwise("Other"),
        )
        .withColumn("_transformed_at", F.current_timestamp())
    )

    # ── Step 7: Filter derived outliers ───────────────────────────────────
    # Remove trips with impossible durations: <= 0 or > 12 hours
    df = df.filter(
        (F.col("trip_duration_minutes") > 0)
        & (F.col("trip_duration_minutes") < 720)
    )

    silver_count = df.count()
    removed = bronze_count - silver_count
    logger.info(f"Silver record count after cleaning: {silver_count:,}")
    logger.info(f"Records removed by quality rules: {removed:,} ({removed/bronze_count*100:.1f}%)")

    return df


def validate_with_great_expectations(df_pandas) -> None:
    """
    Run Great Expectations validation on a sample of the Silver DataFrame.

    Uses GX 1.x ephemeral context — no files written to disk.
    Validates a random sample (up to 100k rows) for speed.

    Raises RuntimeError if any expectation fails.
    """
    import great_expectations as gx

    logger.info(f"Running Great Expectations validation ({len(df_pandas):,} rows)...")

    context = gx.get_context(mode="ephemeral")

    # GX 1.x fluent API: add pandas data source
    data_source = context.data_sources.add_pandas(name="silver_validation")
    data_asset = data_source.add_dataframe_asset(name="yellow_taxi_clean")
    batch_def = data_asset.add_batch_definition_whole_dataframe("full_batch")

    # Define expectation suite
    suite = context.suites.add(
        gx.ExpectationSuite(name="silver_yellow_taxi_suite")
    )

    # Column existence
    for col in ["vendor_id", "fare_amount", "trip_duration_minutes", "pickup_date"]:
        suite.add_expectation(gx.expectations.ExpectColumnToExist(column=col))

    # Non-null checks
    for col in ["tpep_pickup_datetime", "tpep_dropoff_datetime", "fare_amount", "total_amount"]:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=col)
        )

    # Fare amount: positive and within plausible range
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="fare_amount", min_value=0.01, max_value=10_000.0
        )
    )

    # Trip duration: 0-720 minutes
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="trip_duration_minutes", min_value=0.01, max_value=720.0
        )
    )

    # Payment type: valid values only
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="payment_type", value_set=[1, 2, 3, 4, 5]
        )
    )

    # Passenger count: 1-6 for standard NYC taxis
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="passenger_count", min_value=1, max_value=6,
            mostly=0.99,  # Allow 1% of records to be outside (minivans, etc.)
        )
    )

    # Row count: at least 1000 rows expected from a real month of data
    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeGreaterThan(value=1000)
    )

    # Run validation
    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(
            name="silver_validation",
            data=batch_def,
            suite=suite,
        )
    )

    result = validation_def.run(batch_parameters={"dataframe": df_pandas})

    if not result.success:
        failed_expectations = [
            f"  - {r.expectation_config.type}: {r.result}"
            for r in result.results
            if not r.success
        ]
        error_msg = "Great Expectations validation FAILED:\n" + "\n".join(failed_expectations)
        logger.error(error_msg)
        raise RuntimeError(error_msg)

    passed = sum(1 for r in result.results if r.success)
    total = len(result.results)
    logger.info(f"Great Expectations validation PASSED: {passed}/{total} expectations met.")


def write_to_silver(spark: SparkSession, df) -> int:
    """
    Create Silver namespace/table (idempotent) and overwrite by partition.

    Uses Iceberg dynamic partition overwrite:
      - Only partitions present in `df` are replaced
      - Other (_year, _month) partitions are left untouched
      - Safe to re-run: overwrites only the partitions being processed

    Returns total Silver table record count after write.
    """
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")

    # Remove inline SQL comments before executing DDL
    ddl = "\n".join(
        line for line in SILVER_DDL.strip().splitlines()
        if not line.strip().startswith("--")
    )
    spark.sql(ddl)
    logger.info("Silver table created or already exists: local.silver.yellow_taxi_clean")

    # Dynamic partition overwrite mode: replace only partitions in the DataFrame
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    (
        df.writeTo("local.silver.yellow_taxi_clean")
        .option("check-ordering", "false")
        .overwritePartitions()
    )

    count = spark.table("local.silver.yellow_taxi_clean").count()
    logger.info(f"Silver table total records: {count:,}")
    return count


def main() -> None:
    spark = get_spark_session("silver_transform", shuffle_partitions=8)

    try:
        # Step 1: Clean Bronze data
        silver_df = clean_bronze_data(spark)

        # Step 2: Sample for Great Expectations validation (100k rows max for speed)
        sample_size = min(100_000, silver_df.count())
        logger.info(f"Sampling {sample_size:,} rows for GX validation...")
        sample_pandas = silver_df.limit(sample_size).toPandas()

        validate_with_great_expectations(sample_pandas)

        # Step 3: Write to Silver Iceberg table
        write_to_silver(spark, silver_df)

        logger.info("Silver transformation complete.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
