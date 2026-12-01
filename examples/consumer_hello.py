import json

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:19092",
    "group.id": "hello-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe(["upbit.trade.v1"])

count = 0
try:
    while count < 10:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("에러:", msg.error())
            continue
        data = json.loads(msg.value())
        print(msg.partition(), msg.offset(), data["code"], data["trade_price"], data["sequential_id"])
        count += 1
    consumer.commit(asynchronous=False)
finally:
    consumer.close()