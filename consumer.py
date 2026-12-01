import os
import json
import signal
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import clickhouse_connect
from confluent_kafka import Consumer, Producer

KAFKA_BOOTSTRAP = "localhost:19092"
TOPIC = os.getenv("TOPIC", "upbit.trade.v1")
TABLE = os.getenv("TABLE", "raw_trades")
DLQ_TOPIC = "upbit.trade.dlq"
GROUP_ID = os.getenv("GROUP_ID", "clickhouse-loader")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
BATCH_TIMEOUT_SEC = float(os.getenv("BATCH_TIMEOUT_SEC", "2.0"))
EXIT_WHEN_IDLE_SEC = float(os.getenv("EXIT_WHEN_IDLE_SEC", "0"))

COLUMNS = [
    "market", "sequential_id", "trade_ts", "event_ts", "received_at",
    "trade_price", "trade_volume", "ask_bid", "stream_type",
]

stop = False
dlq_failed = 0


class InvalidTrade(ValueError):
    pass


def ms_to_dt(ms):
    # float 나눗셈을 쓰면 밀리초가 1 틀어질 수 있어서 정수로만 계산한다
    return datetime.fromtimestamp(ms // 1000, tz=timezone.utc) + timedelta(milliseconds=ms % 1000)


def parse_trade(raw):
    d = json.loads(raw, parse_float=Decimal)
    if not isinstance(d, dict):
        raise InvalidTrade("메시지가 JSON 객체가 아님")

    price = Decimal(str(d["trade_price"]))
    volume = Decimal(str(d["trade_volume"]))
    seq = int(d["sequential_id"])

    if price <= 0:
        raise InvalidTrade(f"trade_price가 0 이하: {price}")
    if volume <= 0:
        raise InvalidTrade(f"trade_volume이 0 이하: {volume}")
    if d["ask_bid"] not in ("ASK", "BID"):
        raise InvalidTrade(f"ask_bid 값 이상: {d['ask_bid']}")
    if seq <= 0:
        raise InvalidTrade(f"sequential_id가 0 이하: {seq}")

    return (
        d["code"],
        seq,
        ms_to_dt(int(d["trade_timestamp"])),
        ms_to_dt(int(d["timestamp"])),
        ms_to_dt(int(d["_received_at"])),
        price,
        volume,
        d["ask_bid"],
        d["stream_type"],
    )


def reason_of(e):
    if isinstance(e, KeyError):
        return f"필수 필드 누락: {e.args[0]}"
    return f"{type(e).__name__}: {e}"


def on_dlq_delivery(err, msg):
    global dlq_failed
    if err is not None:
        dlq_failed += 1
        print("DLQ 전송 실패:", err)


def insert_with_retry(client, rows):
    for attempt in range(5):
        try:
            client.insert(TABLE, rows, column_names=COLUMNS)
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
    dlq_producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
    })
    consumer.subscribe([TOPIC])

    rows = []
    pending = 0          # 이번 배치에서 읽은 메시지 수 (정상 + 불량)
    batch_started = time.time()
    inserted = 0
    dlq_count = 0
    first_msg_at = None
    last_flush_at = None
    last_activity = time.time()

    def send_to_dlq(msg, reason):
        payload = {
            "reason": reason,
            "source_topic": msg.topic(),
            "source_partition": msg.partition(),
            "source_offset": msg.offset(),
            "failed_at": int(time.time() * 1000),
            "raw": (msg.value() or b"").decode("utf-8", errors="replace"),
        }
        dlq_producer.produce(
            DLQ_TOPIC,
            key=msg.key(),
            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            on_delivery=on_dlq_delivery,
        )
        dlq_producer.poll(0)

    def flush():
        nonlocal rows, pending, inserted, last_flush_at
        if rows:
            insert_with_retry(client, rows)          # 1) 정상 데이터 저장
        remaining = dlq_producer.flush(10)           # 2) DLQ 전송 완료 확인
        if remaining > 0 or dlq_failed > 0:
            raise RuntimeError("DLQ 전송 실패, 커밋하지 않고 종료")
        consumer.commit(asynchronous=False)          # 3) 마지막에 책갈피
        last_flush_at = time.time()
        inserted += len(rows)
        print(f"처리 {pending}건 (적재 {len(rows)}건, 누적 {inserted}건, DLQ 누적 {dlq_count}건)")
        rows = []
        pending = 0

    try:
        while not stop:
            msg = consumer.poll(0.5)
            if msg is not None:
                if msg.error():
                    print("에러:", msg.error())
                else:
                    if first_msg_at is None:
                        first_msg_at = time.time()
                    last_activity = time.time()
                    if pending == 0:
                        batch_started = time.time()
                    pending += 1
                    try:
                        rows.append(parse_trade(msg.value()))
                    except (KeyError, ValueError, TypeError, InvalidOperation) as e:
                        reason = reason_of(e)
                        send_to_dlq(msg, reason)
                        dlq_count += 1
                        print("DLQ로 보냄:", reason)

            if pending and (pending >= BATCH_SIZE or time.time() - batch_started >= BATCH_TIMEOUT_SEC):
                flush()
                if EXIT_WHEN_IDLE_SEC and first_msg_at and pending == 0 \
                        and time.time() - last_activity > EXIT_WHEN_IDLE_SEC:
                    break

        if pending:
            flush()   # 종료 전에 남은 것을 마저 처리
    finally:
        consumer.close()
        print(f"Consumer 종료 (적재 {inserted}건, DLQ {dlq_count}건)")
        if first_msg_at and last_flush_at:
            elapsed = last_flush_at - first_msg_at
            print(f"처리량: {inserted}건 / {elapsed:.2f}초 = 초당 {inserted / elapsed:,.0f}건")


if __name__ == "__main__":
    main()