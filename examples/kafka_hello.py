from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:19092"})


def on_delivery(err, msg):
    if err is not None:
        print("전송 실패:", err)
    else:
        print(f"전송 성공: partition={msg.partition()}, offset={msg.offset()}")


producer.produce(topic="upbit.trade.v1", key="KRW-BTC", value='{"hello": "python"}', on_delivery=on_delivery, )
producer.flush()