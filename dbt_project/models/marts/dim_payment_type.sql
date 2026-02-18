-- models/marts/dim_payment_type.sql
-- Gold: Payment Type Dimension
--
-- Aggregates trip data by payment method.
-- Used by the Streamlit dashboard's "Payment Breakdown" pie chart.
--
-- Grain: one row per payment_type
-- Materialization: TABLE (persisted in dbt_catalog.duckdb)

{{
  config(
    materialized = 'table'
  )
}}

SELECT
    payment_type,
    payment_type_desc,

    -- Volume
    COUNT(*)                                AS total_trips,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS trip_share_pct,

    -- Revenue
    ROUND(SUM(total_amount), 2)             AS total_revenue,
    ROUND(SUM(fare_amount), 2)              AS total_fare,
    ROUND(SUM(tip_amount), 2)               AS total_tips,

    -- Averages
    ROUND(AVG(fare_amount), 2)              AS avg_fare,
    ROUND(AVG(tip_amount), 2)              AS avg_tip,
    ROUND(AVG(total_amount), 2)             AS avg_total,

    -- Tip rate per payment method
    -- Credit card users tip ~20%, cash users rarely tip (recorded as $0)
    ROUND(
        AVG(tip_amount) / NULLIF(AVG(fare_amount), 0) * 100,
        2
    )                                       AS avg_tip_rate_pct,

    -- Trip characteristics by payment type
    ROUND(AVG(trip_distance), 2)            AS avg_trip_distance_miles,
    ROUND(AVG(trip_duration_minutes), 2)    AS avg_trip_duration_minutes,

    -- Airport preference by payment type
    ROUND(
        SUM(CASE WHEN is_airport_trip THEN 1.0 ELSE 0 END)
        / NULLIF(COUNT(*), 0) * 100,
        2
    )                                       AS airport_trip_pct

FROM {{ ref('stg_silver_yellow_taxi') }}

GROUP BY
    payment_type,
    payment_type_desc

ORDER BY total_trips DESC
