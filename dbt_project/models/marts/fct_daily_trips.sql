-- models/marts/fct_daily_trips.sql
-- Gold: Daily Trip Fact Table
--
-- Aggregates Silver trip records to daily granularity.
-- This is the primary fact table used by the Streamlit dashboard's
-- "Daily Trip Volume" and "Revenue Trend" charts.
--
-- Grain: one row per pickup_date
-- Materialization: TABLE (persisted in dbt_catalog.duckdb)

{{
  config(
    materialized = 'table'
  )
}}

SELECT
    pickup_date,
    data_year,
    data_month,

    -- Volume metrics
    COUNT(*)                                        AS total_trips,
    SUM(passenger_count)                            AS total_passengers,
    ROUND(AVG(trip_distance), 2)                    AS avg_trip_distance_miles,

    -- Revenue metrics
    ROUND(SUM(fare_amount), 2)                      AS total_fare_revenue,
    ROUND(SUM(tip_amount), 2)                       AS total_tip_revenue,
    ROUND(SUM(total_amount), 2)                     AS total_revenue,
    ROUND(AVG(fare_amount), 2)                      AS avg_fare_amount,
    ROUND(AVG(tip_amount), 2)                       AS avg_tip_amount,
    ROUND(AVG(total_amount), 2)                     AS avg_total_amount,

    -- Tip rate: tip as percentage of fare
    ROUND(
        SUM(tip_amount) / NULLIF(SUM(fare_amount), 0) * 100,
        2
    )                                               AS overall_tip_rate_pct,

    -- Duration metrics
    ROUND(AVG(trip_duration_minutes), 2)            AS avg_trip_duration_minutes,
    ROUND(MIN(trip_duration_minutes), 2)            AS min_trip_duration_minutes,
    ROUND(MAX(trip_duration_minutes), 2)            AS max_trip_duration_minutes,

    -- Airport trip metrics
    SUM(CASE WHEN is_airport_trip THEN 1 ELSE 0 END)    AS airport_trips,
    ROUND(
        SUM(CASE WHEN is_airport_trip THEN 1.0 ELSE 0 END)
        / NULLIF(COUNT(*), 0) * 100,
        2
    )                                               AS airport_trip_pct,

    -- Revenue per trip (useful efficiency metric)
    ROUND(SUM(total_amount) / NULLIF(COUNT(*), 0), 2) AS revenue_per_trip

FROM {{ ref('stg_silver_yellow_taxi') }}

GROUP BY
    pickup_date,
    data_year,
    data_month

ORDER BY pickup_date
