import json
import time
from confluent_kafka import Producer

# Kafka配置
conf = {
    "bootstrap.servers": "10.84.16.245:9092"
}

# topic
TOPIC = "ma_macd_jc_event"

producer = Producer(conf)
event_time = ['2026-3-13 11:43:20','2026-3-13 11:45:00','2026-3-13 11:46:40','2026-3-13 11:48:20']
event_timestamp = ['1773373400000','1773373500000','1773373600000','1773373700000']

# 测试数据
data = {
  "type": "ma_golden",
  "symbol": "RIVERUSDT",
  "price":30,
  'open_price': 29,
  "status": "live",
  "event_time": event_time[3],
  "event_timestamp": event_timestamp[3],
  "ma": {
    "MA5": 18.809800000000003,
    "MA10": 18.809,
    "MA60": 18.515566666666665
  },
  "macd": {
    "DIF": 0.1235040869696924,
    "DEA": 0.08312564440455189,
    "MACD": 0.040378442565140504
  }
}


def delivery_report(err, msg):
    if err:
        print("消息发送失败:", err)
    else:
        print(f"消息发送成功 -> topic:{msg.topic()} partition:{msg.partition()} offset:{msg.offset()}")


while True:

    payload = json.dumps(data)

    producer.produce(
        TOPIC,
        value=payload.encode("utf-8"),
        callback=delivery_report
    )

    producer.poll(0)

    print("发送数据:", payload)

    time.sleep(2)

producer.flush()