select market, sequential_id, count() as cnt
from {{ ref('stg_trades') }}
group by market, sequential_id
having cnt > 1