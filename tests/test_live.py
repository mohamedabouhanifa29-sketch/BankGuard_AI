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
        assert n == u == p and labels == 71 and alerts > 0
        c.execute(
            "select count(*),sum(amount) from serving.fact_transactions where source='test'"
        )
        assert c.fetchone() == (1200, 538903)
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


def test_scores_match_serving():
    """Trace CDC keys through Kafka scoring into SQL without producing events."""
    import json
    from kafka import KafkaConsumer, TopicPartition
    from ingestion.cdc import db

    def messages(suffix):
        k = KafkaConsumer(
            bootstrap_servers="kafka:9092",
            group_id=None,
            enable_auto_commit=False,
            consumer_timeout_ms=5000,
        )
        try:
            tp = TopicPartition("transactions." + suffix, 0)
            k.assign([tp])
            k.seek_to_beginning()
            end = k.end_offsets([tp])[tp]
            for event in k:
                if event.value:
                    yield json.loads(event.value)
                if event.offset + 1 >= end:
                    return
            pytest.fail("Kafka read incomplete")
        finally:
            k.close()

    raw = {x["after"]["transaction_id"] for x in messages("raw") if x.get("after")}
    scores = {x["transaction_id"]: x for x in messages("scored")}
    assert scores and scores.keys() <= raw
    with db() as conn, conn.cursor() as c:
        c.execute(
            "select transaction_id,prediction,fraud_probability,model_version from serving.fact_transactions where transaction_id=any(%s)",
            (list(scores),),
        )
        rows = c.fetchall()
        assert len(rows) == len(scores)
        for key, prediction, probability, version in rows:
            assert scores[key]["prediction"] == prediction
            assert scores[key]["fraud_probability"] == pytest.approx(probability)
            assert str(scores[key]["model_version"]) == str(version)
        print("scores verified", len(scores))


def test_live_threshold():
    from ingestion.cdc import db

    with db() as conn, conn.cursor() as c:
        c.execute("""
            select count(*) from serving.fact_transactions
            where source='live' and (confirmed is not null or model_version is distinct from '1'
                or fraud_probability is null or fraud_probability not between 0 and 1
                or prediction is distinct from (fraud_probability >= 0.85)::int)
        """)
        assert c.fetchone() == (0,)


def test_generator():
    import json
    from datetime import datetime
    from scripts.simulation import sample

    rows = [json.loads(sample(i)[2]) for i in range(100)]
    assert len({r["transaction_id"] for r in rows}) == len(rows)
    for r in rows:
        assert (
            not {"prediction", "fraud_probability", "isFraud", "isFlaggedFraud"}
            & r.keys()
        )
        assert datetime.fromisoformat(r["ingested"]).tzinfo
        assert r["oldbalanceOrg"] + r["oldbalanceDest"] == pytest.approx(
            r["newbalanceOrig"] + r["newbalanceDest"]
        )
        assert r["amount"] > 0


@pytest.mark.parametrize("scenario", ["normale", "mixte", "suspecte"])
def test_console_scenarios(scenario):
    import json
    from scripts.simulation import sample

    for kind in ("TRANSFER", "CASH_OUT", "DEBIT", "PAYMENT", "CASH_IN"):
        _, key, raw = sample(0, kind, scenario)
        row = json.loads(raw)
        assert row["type"] == kind and key == row["transaction_id"]
        assert not {"prediction", "isFraud", "isFlaggedFraud"} & row.keys()
        assert min(row["newbalanceOrig"], row["newbalanceDest"]) >= 0
        if scenario == "normale":
            assert row["amount"] < row["oldbalanceOrg"]
        else:
            assert row["amount"] == row["oldbalanceOrg"]


def test_small_batch_alignment(monkeypatch):
    from scripts import simulation

    monkeypatch.setattr(simulation.time, "time", lambda: 103.5)
    assert simulation.emission_delay(20, 10) == pytest.approx(1.7)
    assert simulation.emission_delay(200, 10) == 0
    monkeypatch.setattr(simulation.time, "time", lambda: 100.3)
    assert simulation.emission_delay(20, 10) == 0
