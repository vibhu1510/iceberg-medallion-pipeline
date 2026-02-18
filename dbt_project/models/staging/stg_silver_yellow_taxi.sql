-- models/staging/stg_silver_yellow_taxi.sql
-- Staging: thin view over the Silver Iceberg Parquet source
--
-- Purpose:
--   - Re-expose Silver columns with explicit casts and aliases
--   - Enforce column naming conventions for downstream mart models
--   - Apply a final defensive filter (in case Silver has edge-case nulls)
--
-- Materialization: VIEW (no data written to disk)
-- This staging model is referenced by all mart models via {{ ref() }}.

{{
  config(
    materialized = 'view'
  )
}}

SELECT
    -- Vendor
    vendor_id::INTEGER                      AS vendor_id,

    -- Timestamps
    tpep_pickup_datetime::TIMESTAMP         AS pickup_datetime,
    tpep_dropoff_datetime::TIMESTAMP        AS dropoff_datetime,

    -- Trip details
    passenger_count::INTEGER                AS passenger_count,
    trip_distance::DOUBLE                   AS trip_distance,
    rate_code_id::INTEGER                   AS rate_code_id,
    pickup_location_id::INTEGER             AS pickup_location_id,
    dropoff_location_id::INTEGER            AS dropoff_location_id,

    -- Payment
    payment_type::INTEGER                   AS payment_type,
    payment_type_desc::VARCHAR              AS payment_type_desc,

    -- Fare components
    fare_amount::DOUBLE                     AS fare_amount,
    extra::DOUBLE                           AS extra,
    mta_tax::DOUBLE                         AS mta_tax,
    tip_amount::DOUBLE                      AS tip_amount,
    tolls_amount::DOUBLE                    AS tolls_amount,
    improvement_surcharge::DOUBLE           AS improvement_surcharge,
    total_amount::DOUBLE                    AS total_amount,
    congestion_surcharge::DOUBLE            AS congestion_surcharge,
    "Airport_fee"::DOUBLE                   AS airport_fee,

    -- Derived enrichment columns (added by silver_transform.py)
    trip_duration_minutes::DOUBLE           AS trip_duration_minutes,
    is_airport_trip::BOOLEAN                AS is_airport_trip,
    pickup_date::DATE                       AS pickup_date,
    pickup_hour::INTEGER                    AS pickup_hour,

    -- Partition / audit columns
    _year::INTEGER                          AS data_year,
    _month::INTEGER                         AS data_month,
    _ingested_at::TIMESTAMP                 AS ingested_at,
    _transformed_at::TIMESTAMP              AS transformed_at

FROM {{ source('silver', 'yellow_taxi_clean') }}

-- Defensive filter: ensure only valid records reach the Gold layer
WHERE fare_amount > 0
  AND trip_distance >= 0
  AND tpep_pickup_datetime IS NOT NULL
  AND tpep_dropoff_datetime IS NOT NULL
  AND trip_duration_minutes > 0
