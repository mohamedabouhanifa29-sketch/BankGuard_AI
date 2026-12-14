import os

import pytest

pytestmark = pytest.mark.skipif(os.getenv("INTEGRATION") != "1", reason="Docker requis")


def test_serving():
    from kafka import KafkaConsumer, TopicPartition

    from ingestion.cdc import SOURCE, db, status

    assert SOURCE == "test" and status()
    k = KafkaConsumer(bootstrap_servers="kafka:9092", enable_auto_commit=False)
    for name in ("raw", "scored", "alerts"):
        tp = TopicPartition("transactions." + name, 0)
        assert k.end_offsets([tp])[tp] > 0
    k.close()
    with db() as conn, conn.cursor() as c:
        c.execute(
            "select count(*),count(distinct transaction_id),sum(amount),sum(confirmed),sum(prediction),count(fraud_probability) from serving.fact_transactions"
        )
        n, u, volume, labels, alerts, p = c.fetchone()
        assert n == u == p == 1200 and volume == 538903 and labels == 71 and alerts > 0
        c.execute(
            "select sum(alerts),sum(transactions),sum(volume) from serving.gold_hourly_statistics"
        )
        assert c.fetchone() == (alerts, n, volume)
        c.execute("select count(*) from serving.models where split='validation'")
        assert c.fetchone()[0] >= 3
        c.execute(
            "select valid,duplicates from serving.gold_data_quality_metrics where layer='stream'"
        )
        valid, dups = c.fetchone()
        assert valid > 0 and dups > 0
        c.execute("select count(*) from serving.catalog")
        assert c.fetchone()[0] >= 15
