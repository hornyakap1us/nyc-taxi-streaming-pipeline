-- models/staging/stg_yellow_trips_stream.sql
-- -------------------------------------------
-- Staging layer: clean and type the raw streaming data.
-- Identical logic to Project 1 but reads from the streaming source.
-- Includes kafka_ingested_at for streaming latency monitoring.

with source as (

    select * from {{ source('raw_streaming', 'yellow_trips_stream') }}

),

cleaned as (

    select
        -- Identifiers
        vendor_id,

        -- Timestamps
        cast(pickup_datetime  as timestamp) as pickup_at,
        cast(dropoff_datetime as timestamp) as dropoff_at,
        cast(kafka_ingested_at as timestamp) as ingested_at,

        -- Derived time fields
        date(pickup_datetime)                  as pickup_date,
        extract(hour from pickup_datetime)     as pickup_hour,
        extract(dayofweek from pickup_datetime) as pickup_day_of_week,

        -- Streaming latency: seconds between pickup and ingestion
        timestamp_diff(
            cast(kafka_ingested_at as timestamp),
            cast(pickup_datetime   as timestamp),
            second
        ) as ingestion_lag_seconds,

        -- Trip details
        cast(passenger_count as integer)  as passenger_count,
        cast(trip_distance    as numeric) as trip_distance_miles,

        -- Location
        pickup_location_id,
        dropoff_location_id,

        -- Payment
        payment_type,
        cast(fare_amount   as numeric) as fare_amount,
        cast(tip_amount    as numeric) as tip_amount,
        cast(tolls_amount  as numeric) as tolls_amount,
        cast(total_amount  as numeric) as total_amount,

        -- Trip duration
        timestamp_diff(
            cast(dropoff_datetime as timestamp),
            cast(pickup_datetime  as timestamp),
            minute
        ) as trip_duration_minutes

    from source

    where pickup_datetime  is not null
      and dropoff_datetime is not null
      and trip_distance    > 0
      and total_amount     > 0
      and passenger_count  > 0

),

deduped as (

    select *,
        row_number() over (
            partition by vendor_id, pickup_at, dropoff_at, trip_distance_miles, total_amount
            order by ingested_at desc
        ) as row_num
    from cleaned

)

select * from deduped
where row_num = 1
