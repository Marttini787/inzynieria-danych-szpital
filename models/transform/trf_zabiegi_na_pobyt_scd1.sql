select *
from {{ source("szpital_raw", "zabiegi_na_pobyt") }}
qualify row_number() over (partition by pobyt_id, zabieg_id order by updated_at desc) = 1