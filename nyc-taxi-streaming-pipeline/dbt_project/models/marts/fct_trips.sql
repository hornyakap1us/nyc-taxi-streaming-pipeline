-- models/marts/fct_trips.sql
-- --------------------------
-- Fact table: one row per trip.
-- Incremental model partitioned by pickup_date.

{{
    config(
        materialized = 'incremental',
        unique_key   = 'trip_key',
        partition_by = {
            "field": "pickup_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by = ['time_of_day', 'payment_method']
    )
}}

with enriched as (

    select * from {{ ref('int_trips_enriched') }}

    {% if is_incremental() %}
        where ingested_at > (select max(ingested_at) from {{ this }})
    {% endif %}

),

final as (

    select
        -- Surrogate key
        {{ dbt_utils_generate_surrogate_key(['vendor_id', 'pickup_at', 'dropoff_at', 'trip_distance_miles', 'total_amount']) }} as trip_key,

        -- Dimensions
        vendor_id,
        pickup_date,
        pickup_hour,
        time_of_day,
        day_type,
        trip_distance_category,
        payment_method,
        pickup_location_id,
        dropoff_location_id,

        -- Timestamps
        pickup_at,
        dropoff_at,
        ingested_at,
        ingestion_latency_class,

        -- Measures
        passenger_count,
        trip_distance_miles,
        trip_duration_minutes,
        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount,
        tip_pct,

        -- Quality flag
        is_outlier,

        -- Metadata
        current_timestamp() as dbt_updated_at

    from enriched

)

select * from final
