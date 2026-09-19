{{ config(
    materialized='table')
}}

with changes as (

    select *
    from {{ ref('int_listings_changes') }}

),

first_seen as (

    select
        listing_id,
        crawl_ts as event_ts,
        crawl_date as event_date,

        'first_seen' as event_type,
        null as field_name,

        null::double as old_value,
        null::double as new_value,
        null::double as delta,

        prefecture,
        city

    from changes

    where observation_number = 1

),

rent_changes as (

    select
        listing_id,
        crawl_ts as event_ts,
        crawl_date as event_date,

        case
            when rent_yen > previous_rent_yen
                then 'rent_increased'
            else 'rent_decreased'
        end as event_type,

        'rent_yen' as field_name,

        previous_rent_yen as old_value,
        rent_yen as new_value,

        rent_yen - previous_rent_yen as delta,

        prefecture,
        city

    from changes

    where
        previous_rent_yen is not null
        and rent_yen is distinct from previous_rent_yen

),

management_fee_changes as (

    select
        listing_id,
        crawl_ts as event_ts,
        crawl_date as event_date,

        case
            when management_fee > previous_management_fee
                then 'management_fee_increased'
            else 'management_fee_decreased'
        end as event_type,

        'management_fee' as field_name,

        previous_management_fee as old_value,
        management_fee as new_value,

        management_fee - previous_management_fee as delta,

        prefecture,
        city

    from changes

    where
        previous_management_fee is not null
        and management_fee is distinct from previous_management_fee

),

events as (

    select * from first_seen

    union all

    select * from rent_changes

    union all

    select * from management_fee_changes

)

select
    md5(
        listing_id
        || '|'
        || cast(event_ts as varchar)
        || '|'
        || event_type
    ) as event_id,

    *

from events