{{ config(materialized = 'table') }}

with base as (
    select *, CAST(DATE(updated_at) AS DATE) as reference_date
    from {{ source("szpital_raw", "zabiegi_na_pobyt") }}
),
last_version_per_day as (
    select * from base
    qualify row_number() over (partition by pobyt_id, zabieg_id, reference_date order by updated_at desc) = 1
),
version_bounds as (
    select
        pobyt_id, zabieg_id, data_czas, notatki, reference_date,
        reference_date as valid_from,
        lead(reference_date) over (partition by pobyt_id, zabieg_id order by reference_date) - 1 as valid_to
    from last_version_per_day
)
select
    md5(cast(pobyt_id as string) || '_' || cast(zabieg_id as string) || '_' || cast(reference_date as string)) as zabiegi_na_pobyt_sk,
    pobyt_id, zabieg_id, data_czas, notatki,
    valid_from, valid_to,
    case when valid_to is null then true else false end as is_active
from version_bounds