{{ config(materialized = 'table') }}

with base as (
    select *, CAST(DATE(updated_at) AS DATE) as reference_date
    from {{ source("szpital_raw", "personel_medyczny") }}
),
last_version_per_day as (
    select * from base
    qualify row_number() over (partition by id, reference_date order by updated_at desc) = 1
),
version_bounds as (
    select
        id, imie, nazwisko, nr_prawa_wykonywania_zawodu, specjalizacja, komorka_id, reference_date,
        reference_date as valid_from,
        lead(reference_date) over (partition by id order by reference_date) - 1 as valid_to
    from last_version_per_day
)
select
    md5(cast(id as string) || cast(reference_date as string)) as personel_medyczny_sk,
    id, imie, nazwisko, nr_prawa_wykonywania_zawodu, specjalizacja, komorka_id,
    valid_from, valid_to,
    case when valid_to is null then true else false end as is_active
from version_bounds