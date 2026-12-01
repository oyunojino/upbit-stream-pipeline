import json
import signal
import time
import uuid

import websocket

URL = "wss://api.upbit.com/websocket/v1"
MARKETS = ["KRW-BTC"]
PING_INTERVAL = 10   # 10초마다 ping
PING_TIMEOUT = 5     # 5초 안에 응답 없으면 끊김으로 판단
MAX_BACKOFF = 30

stop = False
current_ws = None
count = 0


def build_subscribe():
    return [
        {"ticket": str(uuid.uuid4())},
        {"type": "trade", "codes": MARKETS},
        {"format": "DEFAULT"},
    ]


def on_open(ws):
    ws.send(json.dumps(build_subscribe()))
    print("연결됨, 구독 메시지 전송")


def on_message(ws, message):
    global count
    data = json.loads(message)
    count += 1
    if count % 50 == 0:
        print(f"수신 {count}건, 마지막: {data['code']} {data['trade_price']}")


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
            backoff = 1          # 오래 버텼으면 안정적이었던 것
        print(f"{backoff}초 후 재연결")
        time.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF)

    print("수신기 종료")


if __name__ == "__main__":
    main()