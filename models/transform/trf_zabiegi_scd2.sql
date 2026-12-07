{{ config(materialized = 'table') }}

with base as (
    select *, CAST(DATE(updated_at) AS DATE) as reference_date
    from {{ source("szpital_raw", "zabiegi") }}
),
last_version_per_day as (
    select * from base
    qualify row_number() over (partition by id, reference_date order by updated_at desc) = 1
),
version_bounds as (
    select
        id, nazwa_zabiegu, reference_date,
        reference_date as valid_from,
        lead(reference_date) over (partition by id order by reference_date) - 1 as valid_to
    from last_version_per_day
)
select
    md5(cast(id as string) || cast(reference_date as string)) as zabiegi_sk,
    id, nazwa_zabiegu,
    valid_from, valid_to,
    case when valid_to is null then true else false end as is_active
from version_bounds