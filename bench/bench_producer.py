import json
import random
import sys
import time

from confluent_kafka import Producer

N = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
TOPIC = "upbit.trade.bench"
MARKETS = ["KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE"]

producer = Producer({
    "bootstrap.servers": "localhost:19092",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 20,
})

base_ts = int(time.time() * 1000)
start = time.time()

for i in range(N):
    ts = base_ts + i
    msg = {
        "type": "trade",
        "code": MARKETS[i % len(MARKETS)],
        "timestamp": ts,
        "trade_timestamp": ts,
        "trade_price": round(random.uniform(1000, 90_000_000), 1),
        "trade_volume": round(random.uniform(0.0001, 0.1), 8),
        "ask_bid": random.choice(["ASK", "BID"]),
        "sequential_id": base_ts * 1000 + i,
        "stream_type": "REALTIME",
        "_received_at": ts + 50,
    }
    value = json.dumps(msg).encode("utf-8")
    try:
        producer.produce(TOPIC, key=msg["code"], value=value)
    except BufferError:
        producer.poll(0.5)
        producer.produce(TOPIC, key=msg["code"], value=value)
    if i % 1000 == 0:
        producer.poll(0)

producer.flush()
elapsed = time.time() - start
print(f"{N}건 전송, {elapsed:.2f}초, 초당 {N / elapsed:,.0f}건")