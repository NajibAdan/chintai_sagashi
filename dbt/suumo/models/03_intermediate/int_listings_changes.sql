with snapshots as (

    select
        listing_id,
        crawl_date,
        crawl_ts,

        rent_yen,
        management_fee,
        deposit,
        gratuity,

        prefecture,
        city,

        lag(rent_yen) over (
            partition by listing_id
            order by crawl_ts
        ) as previous_rent_yen,

        lag(management_fee) over (
            partition by listing_id
            order by crawl_ts
        ) as previous_management_fee,

        lag(deposit) over (
            partition by listing_id
            order by crawl_ts
        ) as previous_deposit,

        lag(gratuity) over (
            partition by listing_id
            order by crawl_ts
        ) as previous_gratuity,

        row_number() over (
            partition by listing_id
            order by crawl_ts
        ) as observation_number

    from {{ ref('fct_listing_snapshots') }}

)

select *
from snapshots