-- tests/assert_no_negative_fares.sql
-- Returns rows that fail the assertion.
-- A passing test returns 0 rows.

select
    trip_key,
    fare_amount,
    total_amount
from {{ ref('fct_trips') }}
where fare_amount  < 0
   or total_amount < 0
