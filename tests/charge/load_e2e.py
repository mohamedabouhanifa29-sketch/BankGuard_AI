"""Run inside the BankGuard job image. Append synthetic replays, never reset offsets."""

from datetime import datetime
import json
import math
import time
from kafka import KafkaConsumer, TopicPartition
from ingestion.cdc import db, replay, status, SOURCE


def measure(rate, seconds=60):
    assert SOURCE == "test" and status()
    tp = TopicPartition("transactions.raw", 0)
    k = KafkaConsumer(
        bootstrap_servers="kafka:9092",
        group_id=None,
        enable_auto_commit=False,
        consumer_timeout_ms=15000,
    )
    start = k.end_offsets([tp])[tp]
    k.assign([tp])
    k.seek(tp, start)
    with db() as conn, conn.cursor() as c:
        c.execute("select max(value) from serving.metrics where metric='offset'")
        assert c.fetchone()[0] == start
        c.execute("select clock_timestamp()")
        t = c.fetchone()[0]
        c.execute(
            "select count(*),sum(amount),sum(prediction) from serving.fact_transactions"
        )
        baseline = c.fetchone()
    n = rate * seconds
    for pos in range(0, n, 1200):
        replay(rate, min(1200, n - pos))
    raw = []
    for event in k:
        obj = json.loads(event.value)["after"]
        raw.append(
            (
                event.offset,
                obj["event_id"],
                datetime.fromisoformat(json.loads(obj["body"])["ingested"]),
            )
        )
        if len(raw) == n:
            break
    k.close()
    assert len(raw) == n
    for _ in range(240):
        with db() as conn, conn.cursor() as c:
            c.execute(
                "select ts,value from serving.metrics where metric='offset' and ts>=%s order by ts",
                (t,),
            )
            marks = c.fetchall()
            c.execute(
                "select count(*) from serving.metrics where metric='processing_errors' and ts>=%s",
                (t,),
            )
            errors = c.fetchone()[0]
        if marks and marks[-1][1] >= start + n:
            break
        if errors:
            raise RuntimeError("Spark error")
        time.sleep(2)
    else:
        raise TimeoutError("offset")
    with db() as conn, conn.cursor() as c:
        c.execute(
            "select event_id from events where (body::jsonb->>'ingested')::timestamptz >= %s",
            (t,),
        )
        expected = {x[0] for x in c.fetchall()}
        c.execute(
            "select count(*),count(distinct transaction_id),sum(amount),sum(prediction) from serving.fact_transactions"
        )
        a, b, vol, alerts = c.fetchone()
        c.execute(
            "select total,valid,rejected,duplicates from serving.gold_data_quality_metrics where layer='stream'"
        )
        quality = c.fetchone()
    actual = {x[1] for x in raw}
    lat = sorted(
        (next(ts for ts, end in marks if end > offset) - sent).total_seconds()
        for offset, _, sent in raw
    )
    duration = (marks[-1][0] - t).total_seconds()
    prev = start
    peak = 0
    for stamp, end in marks:
        peak = max(peak, start + sum(sent <= stamp for _, _, sent in raw) - prev)
        prev = end
    result = dict(
        rate=rate,
        n=n,
        start=start,
        end=marks[-1][1],
        seconds=round(duration, 3),
        effective=round(n / duration, 2),
        latency_s=[round(lat[math.ceil(n * p) - 1], 3) for p in (0.50, 0.95, 0.99)],
        backlog_peak=peak,
        errors=errors,
        lost=len(expected - actual),
        extra=len(actual - expected),
        duplicate_events=n - len(actual),
        duplicate_facts=a - b,
        facts=a,
        amount=float(vol),
        alerts=alerts,
        quality=quality,
        batches=len(marks),
    )
    print("RESULT", json.dumps(result), flush=True)
    assert (
        expected == actual
        and len(expected) == n
        and quality[0] == start + n
        and a == b
        and (a, vol, alerts) == baseline
    )


if __name__ == "__main__":
    import sys

    measure(int(sys.argv[1]), int(sys.argv[2]))
