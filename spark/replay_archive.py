"""Rapprochement en lecture seule des faits historiques PaySim déjà publiés."""

import main as lake
from ingestion.cdc import ARCHIVE_REPLAY, db
from ml.model import infer
from pyspark.sql import functions as F

if not ARCHIVE_REPLAY:
    raise RuntimeError("ARCHIVE_REPLAY=1 et SOURCE=paysim requis")
lake.ROOT += "/replay/"
s = lake.s


def process(events, batch_id):
    if events.isEmpty():
        return
    raw = events.selectExpr(
        "cast(value as string) raw",
        "timestamp received",
        "topic",
        "offset",
        "partition",
        "concat(topic,':',partition,':',offset) event_id",
    )
    bronze = lake.merge(raw, "bronze_stream", "event_id")
    silver = lake.clean(bronze, "stream")
    ids = raw.select(
        F.get_json_object("raw", "$.after.transaction_id").alias("transaction_id")
    ).distinct()
    tx = silver.join(ids, "transaction_id")
    tx.createOrReplaceTempView("transactions")
    features = s.sql(open("spark/sql/features.sql").read())
    pred = infer(features, lake.META)
    msg = pred.join(
        tx.select(
            "transaction_id", "business_time", "ingested", "amount", "type", "source"
        ),
        "transaction_id",
    ).cache()
    rows = msg.collect()
    if not rows or len(rows) > 2000:
        raise ValueError("Taille de contrôle invalide")
    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "select transaction_id,model_version,amount,prediction,fraud_probability from paysim.fact_transactions where transaction_id=ANY(%s)",
            ([r.transaction_id for r in rows],),
        )
        canonical = {r[0]: r[1:] for r in cur.fetchall()}
    for r in rows:
        version, amount, alert, score = canonical[r.transaction_id]
        if (version, amount, alert) != (r.model_version, r.amount, r.prediction) or abs(
            score - r.fraud_probability
        ) > 1e-9:
            raise ValueError("Divergence pour " + r.transaction_id)
    lake.merge(msg, "gold_reconciled", "transaction_id")
    lake.publish(msg, "scored")
    lake.publish(msg.filter("prediction=1"), "alerts")
    print(
        "PaySim CDC",
        batch_id,
        "scores concordants",
        len(rows),
        "alertes",
        sum(r.prediction for r in rows),
    )
    msg.unpersist()
    lake.read("quality_stream").show(truncate=False)


reader = (
    s.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "paysim.raw")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 2000)
    .load()
)
reader.writeStream.foreachBatch(process).option(
    "checkpointLocation", lake.ROOT + "checkpoint"
).trigger(availableNow=True).start().awaitTermination()
s.stop()
