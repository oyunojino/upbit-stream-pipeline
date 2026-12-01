import json
import uuid
import websocket

URL = "wss://api.upbit.com/websocket/v1"
count = 0


def on_open(ws):
    # 연결되면 무엇을 받을지 구독 메시지를 한 번 보낸다
    msg = [
        {"ticket": str(uuid.uuid4())},
        {"type": "trade", "codes": ["KRW-BTC"]},
        {"format": "DEFAULT"},
    ]
    ws.send(json.dumps(msg))
    print("연결됨, 구독 메시지 전송")


def on_message(ws, message):
    global count
    data = json.loads(message)
    print(
        data["code"],
        data["trade_price"],
        data["trade_volume"],
        data["ask_bid"],
        data["sequential_id"],
        data["stream_type"],
    )
    count += 1
    if count >= 20:
        ws.close()


def on_error(ws, error):
    print("에러:", error)


def on_close(ws, status_code, msg):
    print("연결 종료", status_code, msg)


ws = websocket.WebSocketApp(
    URL,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close,
)
ws.run_forever()