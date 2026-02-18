-- models/marts/rpt_monthly_summary.sql
-- Gold: Monthly Summary Report
--
-- Aggregates daily trip data to monthly granularity.
-- This is the primary source for the Streamlit landing page KPIs
-- and monthly bar charts.
--
-- Grain: one row per (data_year, data_month)
-- Materialization: TABLE (persisted in dbt_catalog.duckdb)

{{
  config(
    materialized = 'table'
  )
}}

SELECT
    data_year,
    data_month,
    DATE_TRUNC('month', pickup_date)                AS month_start,

    -- Volume
    COUNT(*)                                        AS total_trips,
    COUNT(DISTINCT pickup_date)                     AS active_days,
    ROUND(COUNT(*) * 1.0 / COUNT(DISTINCT pickup_date), 0) AS avg_daily_trips,

    -- Passengers
    SUM(passenger_count)                            AS total_passengers,
    ROUND(AVG(passenger_count), 2)                  AS avg_passengers_per_trip,

    -- Revenue
    ROUND(SUM(total_amount), 2)                     AS total_revenue,
    ROUND(SUM(fare_amount), 2)                      AS total_fare_revenue,
    ROUND(SUM(tip_amount), 2)                       AS total_tip_revenue,
    ROUND(SUM(tolls_amount), 2)                     AS total_tolls_revenue,

    -- Averages
    ROUND(AVG(fare_amount), 2)                      AS avg_fare,
    ROUND(AVG(total_amount), 2)                     AS avg_total_per_trip,
    ROUND(AVG(tip_amount), 2)                       AS avg_tip,
    ROUND(AVG(trip_distance), 2)                    AS avg_distance_miles,
    ROUND(AVG(trip_duration_minutes), 2)            AS avg_duration_minutes,

    -- Revenue efficiency
    ROUND(SUM(total_amount) / NULLIF(COUNT(*), 0), 2)  AS revenue_per_trip,
    ROUND(
        SUM(tip_amount) / NULLIF(SUM(fare_amount), 0) * 100,
        2
    )                                               AS overall_tip_rate_pct,

    -- Airport trips
    SUM(CASE WHEN is_airport_trip THEN 1 ELSE 0 END)   AS airport_trips,
    ROUND(
        SUM(CASE WHEN is_airport_trip THEN 1.0 ELSE 0 END)
        / NULLIF(COUNT(*), 0) * 100,
        2
    )                                               AS airport_trip_pct,

    -- Payment mix (credit card dominance metric)
    ROUND(
        SUM(CASE WHEN payment_type = 1 THEN 1.0 ELSE 0 END)
        / NULLIF(COUNT(*), 0) * 100,
        2
    )                                               AS credit_card_trip_pct

FROM {{ ref('stg_silver_yellow_taxi') }}

GROUP BY
    data_year,
    data_month,
    DATE_TRUNC('month', pickup_date)

ORDER BY data_year, data_month
