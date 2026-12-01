select
    market,
    sequential_id,
    trade_ts,
    toTimeZone(trade_ts, 'Asia/Seoul') as trade_ts_kst,
    received_at,
    trade_price as price,
    trade_volume as volume,
    toDecimal128(trade_price, 8) * toDecimal128(trade_volume, 8) as trade_value,
    ask_bid,
    stream_type,
    dateDiff('millisecond', trade_ts, received_at) as ingest_delay_ms
from {{ source('market', 'raw_trades') }} final