import json
import signal
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import clickhouse_connect
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:19092"
TOPIC = "upbit.trade.v1"
GROUP_ID = "clickhouse-loader"
BATCH_SIZE = 500
BATCH_TIMEOUT_SEC = 2.0

COLUMNS = [
    "market", "sequential_id", "trade_ts", "event_ts", "received_at",
    "trade_price", "trade_volume", "ask_bid", "stream_type",
]

stop = False


def ms_to_dt(ms):
    # float 나눗셈을 쓰면 밀리초가 1 틀어질 수 있어서 정수로만 계산한다
    return datetime.fromtimestamp(ms // 1000, tz=timezone.utc) + timedelta(milliseconds=ms % 1000)


def parse_trade(raw):
    d = json.loads(raw, parse_float=Decimal)
    return (
        d["code"],
        int(d["sequential_id"]),
        ms_to_dt(int(d["trade_timestamp"])),
        ms_to_dt(int(d["timestamp"])),
        ms_to_dt(int(d["_received_at"])),
        Decimal(str(d["trade_price"])),
        Decimal(str(d["trade_volume"])),
        d["ask_bid"],
        d["stream_type"],
    )


def insert_with_retry(client, rows):
    for attempt in range(5):
        try:
            client.insert("raw_trades", rows, column_names=COLUMNS)
            return
        except Exception as e:
            wait = min(2 ** attempt, 30)
            print(f"INSERT 실패({e}), {wait}초 후 재시도")
            time.sleep(wait)
    raise RuntimeError("INSERT 5회 실패")


def handle_signal(signum, frame):
    global stop
    stop = True
    print("\n종료 신호 받음")


def main():
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    client = clickhouse_connect.get_client(
        host="localhost", port=8123,
        username="pipeline", password="pipeline", database="market",
    )
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    rows = []
    batch_started = time.time()
    inserted = 0
    skipped = 0

    def flush():
        nonlocal rows, inserted
        insert_with_retry(client, rows)        # 1) 먼저 DB에 저장
        consumer.commit(asynchronous=False)    # 2) 성공한 뒤에 책갈피
        inserted += len(rows)
        print(f"적재 {len(rows)}건 (누적 {inserted}건, 건너뜀 {skipped}건)")
        rows = []

    try:
        while not stop:
            msg = consumer.poll(0.5)
            if msg is not None:
                if msg.error():
                    print("에러:", msg.error())
                else:
                    try:
                        if not rows:
                            batch_started = time.time()
                        rows.append(parse_trade(msg.value()))
                    except (KeyError, ValueError, TypeError, InvalidOperation) as e:
                        skipped += 1
                        print("변환 실패, 건너뜀:", repr(e))

            if rows and (len(rows) >= BATCH_SIZE or time.time() - batch_started >= BATCH_TIMEOUT_SEC):
                flush()

        if rows:
            flush()   # 종료 전에 남은 것을 마저 저장
    finally:
        consumer.close()
        print(f"Consumer 종료 (적재 {inserted}건, 건너뜀 {skipped}건)")


if __name__ == "__main__":
    main()