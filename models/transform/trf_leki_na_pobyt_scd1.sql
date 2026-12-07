select *
from {{ source("szpital_raw", "leki_na_pobyt") }}
qualify row_number() over (partition by pobyt_id, lek_id order by updated_at desc) = 1