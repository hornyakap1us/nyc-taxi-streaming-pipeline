-- models/marts/dim_pickup_zones.sql
-- -----------------------------------
-- Current state dimension table for NYC taxi zones.
-- The historical tracking is handled by the snapshot (snapshots/snap_pickup_zones.sql).
-- This model always reflects the CURRENT state of each zone.

{{ config(materialized='table') }}

with source as (

    select
        zone_id,
        zone_name,
        borough
    from `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`

),

deduped as (

    select *,
        row_number() over (
            partition by zone_id
            order by zone_id
        ) as row_num
    from source

),

final as (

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
    from deduped
    where row_num = 1

)

select * from final
