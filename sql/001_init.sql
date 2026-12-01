CREATE DATABASE IF NOT EXISTS market;

CREATE TABLE IF NOT EXISTS market.raw_trades
(
    market        LowCardinality(String),
    sequential_id UInt64,
    trade_ts      DateTime64(3, 'UTC'),
    event_ts      DateTime64(3, 'UTC'),
    received_at   DateTime64(3, 'UTC'),
    trade_price   Decimal(18, 8),
    trade_volume  Decimal(18, 8),
    ask_bid       LowCardinality(String),
    stream_type   LowCardinality(String),
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(trade_ts)
ORDER BY (market, sequential_id);