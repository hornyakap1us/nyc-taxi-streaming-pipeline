-- snapshots/snap_pickup_zones.sql
-- ---------------------------------
-- Type 2 SCD snapshot for NYC taxi zones.
--
-- How dbt snapshots work:
-- On first run: copies all rows from the source and adds:
--   - dbt_scd_id:     unique ID for each snapshot row
--   - dbt_updated_at: when this row was last changed
--   - dbt_valid_from: when this version became active
--   - dbt_valid_to:   when this version was superseded (NULL = current)
--
-- On subsequent runs: dbt compares source to snapshot.
-- If a row changed, it:
--   1. Closes the old row by setting dbt_valid_to = current_timestamp
--   2. Inserts a new row with dbt_valid_from = current_timestamp
--
-- This means you can query zone names as they were at any point in time:
--   WHERE dbt_valid_from <= trip_pickup_at
--     AND (dbt_valid_to > trip_pickup_at OR dbt_valid_to IS NULL)

{% snapshot snap_pickup_zones %}

{{
    config(
        target_schema = 'snapshots',
        unique_key    = 'zone_id',
        strategy      = 'check',
        check_cols    = ['zone_name', 'borough'],
        invalidate_hard_deletes = True
    )
}}

with source as (

    select
        zone_id,
        zone_name,
        borough,
        case borough
            when 'Manhattan'     then 'core'
            when 'Brooklyn'      then 'outer'
            when 'Queens'        then 'outer'
            when 'Bronx'         then 'outer'
            when 'Staten Island' then 'outer'
            else 'unknown'
        end as borough_region
    from `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`
    qualify row_number() over (partition by zone_id order by zone_id) = 1

)

select * from source

{% endsnapshot %}
