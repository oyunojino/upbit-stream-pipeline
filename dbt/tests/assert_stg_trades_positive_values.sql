select *
from {{ ref('stg_trades') }}
where price <= 0 or volume <= 0