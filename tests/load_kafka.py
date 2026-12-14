from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
import time
import uuid

k = dict(bootstrap_servers="kafka:9092")
topic = "audit.load." + uuid.uuid4().hex
admin = KafkaAdminClient(**k)
admin.create_topics([NewTopic(topic, 1, 1)])
consumer = KafkaConsumer(
    **k,
    group_id=None,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    consumer_timeout_ms=10000,
)
consumer.assign([TopicPartition("transactions.raw", 0)])
v = next(consumer).value
p = KafkaProducer(**k, acks="all")
t = time.monotonic()
for i in range(3000):
    for j in range(10):
        p.send(topic, v, key=str(10 * i + j).encode())
    time.sleep(max(0, t + (i + 1) / 10 - time.monotonic()))
    if i % 300 == 299:
        print(i + 1, round(time.monotonic() - t, 2))
p.flush()
print("sent", 30000, len(v), time.monotonic() - t)
consumer.assign([TopicPartition(topic, 0)])
consumer.seek_to_beginning()
for i, x in enumerate(consumer):
    assert x.value == v and int(x.key) == i
    if i == 29999:
        break
assert i == 29999
print("verified", i + 1)
admin.delete_topics([topic])
