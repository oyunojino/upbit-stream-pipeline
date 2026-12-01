import json
import signal
import time
import uuid

import websocket
from confluent_kafka import Producer

URL = "wss://api.upbit.com/websocket/v1"
MARKETS = ["KRW-BTC"]
KAFKA_BOOTSTRAP = "localhost:19092"
TOPIC = "upbit.trade.v1"
PING_INTERVAL = 10
PING_TIMEOUT = 5
MAX_BACKOFF = 30

stop = False
current_ws = None
delivered = 0
failed = 0

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 20,
})


def build_subscribe():
    return [
        {"ticket": str(uuid.uuid4())},
        {"type": "trade", "codes": MARKETS},
        {"format": "DEFAULT"},
    ]


def on_delivery(err, msg):
    global delivered, failed
    if err is not None:
        failed += 1
        print("전송 실패:", err)
        return
    delivered += 1
    if delivered % 100 == 0:
        print(f"전송 {delivered}건 완료 (실패 {failed}건)")


def on_open(ws):
    ws.send(json.dumps(build_subscribe()))
    print("연결됨, 구독 메시지 전송")


def on_message(ws, message):
    data = json.loads(message)
    data["_received_at"] = int(time.time() * 1000)  # 우리가 받은 시각(ms)
    try:
        producer.produce(
            topic=TOPIC,
            key=data.get("code"),
            value=json.dumps(data).encode("utf-8"),
            on_delivery=on_delivery,
        )
    except BufferError:
        producer.poll(1)  # 내부 버퍼가 가득 차면 잠시 비워 주고 한 번 더 시도
        producer.produce(
            topic=TOPIC,
            key=data.get("code"),
            value=json.dumps(data).encode("utf-8"),
            on_delivery=on_delivery,
        )
    producer.poll(0)  # 전송 결과 콜백을 처리


def on_error(ws, error):
    print("에러:", error)


def on_close(ws, status_code, msg):
    print("연결 종료", status_code, msg)


def handle_signal(signum, frame):
    global stop
    stop = True
    print("\n종료 신호 받음")
    if current_ws is not None:
        current_ws.close()


def main():
    global current_ws
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    backoff = 1
    while not stop:
        started = time.time()
        current_ws = websocket.WebSocketApp(
            URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        current_ws.run_forever(ping_interval=PING_INTERVAL, ping_timeout=PING_TIMEOUT)

        if stop:
            break
        if time.time() - started > 60:
            backoff = 1
        print(f"{backoff}초 후 재연결")
        time.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF)

    remaining = producer.flush(10)
    print(f"수신기 종료 (전송 {delivered}건, 실패 {failed}건, 미전송 {remaining}건)")


if __name__ == "__main__":
    main()