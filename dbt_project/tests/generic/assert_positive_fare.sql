-- tests/generic/assert_positive_fare.sql
-- Singular test: assert no negative or zero revenue in the Gold fact table
--
-- dbt singular tests: a SQL query that returns 0 rows means the test PASSES.
-- Any rows returned = test FAILS (the pipeline is blocked).
--
-- What this catches:
--   - Data corruption where aggregated fare revenue ends up negative
--   - DuckDB aggregation edge cases with NULL handling
--   - Rounding errors that push totals to 0 or negative

SELECT
    pickup_date,
    total_fare_revenue,
    total_revenue
FROM {{ ref('fct_daily_trips') }}
WHERE total_fare_revenue <= 0
   OR total_revenue <= 0

-- Expect: 0 rows returned (all revenues should be positive after Silver cleaning)
