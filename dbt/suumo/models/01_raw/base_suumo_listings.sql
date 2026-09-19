{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='crawl_date',
    begin='2025-10-10',
    batch_size='day'
) }}

with source as (
    select *, filename from {{ source('suumo_raw', 'listings') }}
)

select * from source