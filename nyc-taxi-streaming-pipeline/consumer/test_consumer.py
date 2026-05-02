from confluent_kafka import Consumer
import json
import sys
sys.path.insert(0, '../producer')
from config import get_consumer_config, TOPIC

#consumer = Consumer(get_consumer_config(group_id="test-group"))
import time
consumer = Consumer(get_consumer_config(group_id=f"test-group-{int(time.time())}"))
consumer.subscribe([TOPIC])

print("Reading 5 messages from Kafka...")
count = 0
while count < 5:
    msg = consumer.poll(timeout=5.0)
    if msg is None:
        print("No more messages")
        break
    if msg.error():
        print(f"Error: {msg.error()}")
        break
    data = json.loads(msg.value().decode("utf-8"))
    print(f"pickup_datetime type: {type(data['pickup_datetime'])}, value: {data['pickup_datetime']}")
    count += 1

consumer.close()