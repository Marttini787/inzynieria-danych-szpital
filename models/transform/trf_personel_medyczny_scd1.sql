select *
from {{ source("szpital_raw", "personel_medyczny") }}
qualify row_number() over (partition by id order by updated_at desc) = 1