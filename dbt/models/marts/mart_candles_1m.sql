{{ config(materialized='table', engine='MergeTree()', order_by='(market, candle_ts)') }}

select
    market,
    toStartOfMinute(trade_ts) as candle_ts,
    argMin(price, (trade_ts, sequential_id)) as open_price,
    max(price) as high_price,
    min(price) as low_price,
    argMax(price, (trade_ts, sequential_id)) as close_price,
    sum(volume) as total_volume,
    sum(trade_value) as total_value,
    count() as trade_count,
    sumIf(volume, ask_bid = 'BID') as buy_volume,
    sumIf(volume, ask_bid = 'ASK') as sell_volume
from {{ ref('stg_trades') }}
group by market, candle_ts