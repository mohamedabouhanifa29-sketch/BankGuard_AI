import time

import requests
from kafka import KafkaConsumer, TopicPartition

from ingestion.cdc import db, status

last = None
while True:
    values = {"monitor": 1, "errors": 0}
    try:
        values["connect"] = int(status())
        k = KafkaConsumer(bootstrap_servers="kafka:9092", enable_auto_commit=False)
        part = TopicPartition("transactions.raw", 0)
        end = k.end_offsets([part])[part]
        k.close()
        values["events"] = end
        if last:
            values["tps"] = (end - last[0]) / (time.time() - last[1])
        last = end, time.time()
    except Exception as e:
        print(type(e).__name__)
        values.update(connect=0, errors=1)
    try:
        values["mlflow"] = int(requests.get("http://mlflow:5000/health", timeout=3).ok)
    except requests.RequestException:
        values["mlflow"] = 0
    with db() as conn, conn.cursor() as c:
        c.execute(
            "select coalesce(max(value),0) from serving.metrics where metric='offset'"
        )
        if last:
            values["lag"] = max(0, last[0] - c.fetchone()[0])
        c.execute(
            "select count(*) from serving.metrics where metric='spark_heartbeat' and ts>now()-interval '90 seconds'"
        )
        values["spark"] = int(c.fetchone()[0] > 0)
        c.executemany(
            "insert into serving.metrics(metric,value) values (%s,%s)",
            list(values.items()),
        )
    time.sleep(15)
