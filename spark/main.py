import json
import os
import sys
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from ingestion.cdc import SOURCE, TOPICS, db
from ingestion.data import FIELDS, TYPES

ROOT = "/lake/" + SOURCE + "/"
META = json.load(open(f"data/ready/{SOURCE}.json"))
s = (
    SparkSession.builder.master("local[2]")
    .appName("BankGuard")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "48" if SOURCE == "paysim" else "2")
    .config(
        "spark.databricks.delta.snapshotPartitions", "1" if SOURCE == "test" else "2"
    )
    .config("spark.sql.files.maxPartitionBytes", "32m")
    .config("spark.sql.parquet.columnarReaderBatchSize", "1024")
    .config("spark.driver.extraJavaOptions", "-XX:ActiveProcessorCount=2")
    .getOrCreate()
)
s.sparkContext.setLogLevel("ERROR")


def read(name):
    return s.read.format("delta").load(ROOT + name)


def exists(name):
    return os.path.isdir(ROOT + name + "/_delta_log")


def save(df, name):
    print("Delta", name, flush=True)
    if SOURCE == "test":
        df = df.coalesce(1)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        ROOT + name
    )
    return read(name)


def merge(df, name, key):
    if not exists(name):
        return save(df, name)
    df.createOrReplaceTempView("incoming")
    df.sparkSession.sql(
        f"MERGE INTO delta.`{ROOT + name}` d USING incoming i ON d.{key}=i.{key} WHEN NOT MATCHED THEN INSERT *"
    )
    return read(name)


def raw():
    lines = s.read.text(f"data/ready/{SOURCE}.csv").filter(
        "not startswith(value,'transaction_id,')"
    )
    return save(
        lines.selectExpr(
            "value as raw",
            "current_timestamp() as received",
            "'csv' as topic",
            "cast(null as bigint) as offset",
            "cast(null as int) as partition",
            "split(value,',')[0] as event_id",
        ),
        "bronze_batch",
    )


def clean(df, layer, incremental=False):
    cols = ["transaction_id"] + FIELDS
    if layer == "batch":
        schema = ", ".join(x + " STRING" for x in cols)
        parsed = (
            df.withColumn("r", F.from_csv("raw", schema))
            .select("*", "r.*")
            .drop("r")
            .withColumn("source", F.lit(SOURCE))
            .withColumn("ingested", F.col("received"))
        )
    else:
        schema = StructType()
        for x in cols + ["source", "ingested"]:
            schema.add(x, StringType())
        parsed = (
            df.withColumn(
                "r", F.from_json(F.get_json_object("raw", "$.after.body"), schema)
            )
            .select("*", "r.*")
            .drop("r")
            .withColumn("ingested", F.expr("try_cast(ingested as timestamp)"))
        )
    parsed = parsed.withColumn("type", F.upper(F.trim("type")))
    for x in [
        "step",
        "isFraud",
        "isFlaggedFraud",
        "amount",
        "oldbalanceOrg",
        "newbalanceOrig",
        "oldbalanceDest",
        "newbalanceDest",
    ]:
        dtype = "int" if x in ["step", "isFraud", "isFlaggedFraud"] else "decimal(22,2)"
        parsed = parsed.withColumn(x, F.expr(f"try_cast({x} as {dtype})"))
    checks = {
        "identité": F.col("transaction_id").rlike(
            "^" + SOURCE + "-" + META["sha256"] + "-[1-9][0-9]*$"
        )
        & (F.col("source") == SOURCE),
        "temps": F.col("step").between(1, 743) & F.col("ingested").isNotNull(),
        "type": F.col("type").isin(TYPES),
        "montant": F.col("amount") >= 0,
        "comptes": (F.length("nameOrig") > 0) & (F.length("nameDest") > 0),
        "soldes": F.expr(
            "least(oldbalanceOrg,oldbalanceDest,newbalanceOrig,newbalanceDest)>=0 and oldbalanceOrg is not null and oldbalanceDest is not null and newbalanceOrig is not null and newbalanceDest is not null"
        ),
    }
    if layer == "batch":
        checks["labels"] = F.col("isFraud").isin(0, 1) & F.col("isFlaggedFraud").isin(
            0, 1
        )
    parsed = parsed.withColumn(
        "reason",
        F.concat_ws(
            ",",
            *[F.when(~F.coalesce(v, F.lit(False)), k) for k, v in checks.items()],
        ),
    ).persist(StorageLevel.DISK_ONLY)
    groups = parsed.groupBy("reason").count().collect()
    import great_expectations as gx
    import pandas as pd

    ctx = gx.get_context(mode="ephemeral")
    asset = ctx.data_sources.add_pandas(name="qualite").add_dataframe_asset(
        name="motifs"
    )
    batch = asset.add_batch_definition_whole_dataframe("controle").get_batch(
        batch_parameters={"dataframe": pd.DataFrame([x.asDict() for x in groups])}
    )
    result = batch.validate(
        gx.expectations.ExpectColumnValuesToBeInSet(column="reason", value_set=[""])
    )
    print("GX", result.success, groups)
    bad = parsed.filter("reason<>''")
    if incremental:
        if not result.success or not exists("quarantine_stream"):
            merge(bad, "quarantine_stream", "event_id")
    else:
        save(bad, "quarantine_" + layer)
    if not result.success:
        publish(bad.select("event_id", "reason", "received"), "dlq", "event_id")
    ok = (
        parsed.filter("reason=''")
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("transaction_id").orderBy("received", "event_id")
            ),
        )
        .filter("rn=1")
    )
    for c in ["nameOrig", "nameDest"]:
        ok = ok.withColumn(
            c,
            F.sha2(
                F.concat(
                    F.lit(os.getenv("ACCOUNT_KEY") or os.environ["BI_PASSWORD"]),
                    F.col(c),
                ),
                256,
            ),
        )
    ok = ok.withColumn(
        "business_time", F.expr("timestamp'2000-01-01' + (step-1)*interval 1 hour")
    ).drop("raw", "reason", "rn")
    if incremental:
        out = merge(ok, "silver_stream", "transaction_id")
        parsed.unpersist()
        return out
    out = save(ok, "silver_" + layer)
    n = sum(x["count"] for x in groups)
    rejected = sum(x["count"] for x in groups if x["reason"])
    valid = out.count()
    save(
        s.createDataFrame(
            [(layer, n, valid, rejected, n - valid - rejected, rejected / n)],
            "layer string,total long,valid long,rejected long,duplicates long,rejection_rate double",
        ).withColumn("updated", F.current_timestamp()),
        "quality_" + layer,
    )
    parsed.unpersist()
    return out


def publish(df, suffix, key="transaction_id"):
    (
        df.select(F.col(key).alias("key"), F.to_json(F.struct("*")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("topic", TOPICS + suffix)
        .save()
    )


def gold():
    layers = [x for x in ["batch", "stream"] if exists("silver_" + x)]
    df = read("silver_" + layers[0])
    q = read("quality_" + layers[0])
    if len(layers) > 1:
        more = read("silver_stream")
        df = df.unionByName(
            more.join(df.select("transaction_id"), "transaction_id", "left_anti")
        )
        q = q.unionByName(read("quality_stream"))
    save(q, "gold_data_quality_metrics")
    tx = save(df, "gold_transactions")
    tx.createOrReplaceTempView("transactions")
    return save(s.sql(open("spark/sql/features.sql").read()), "gold_ml_features")


def consume(events, bid):
    started = time.time()
    events.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        process_batch(events, bid, started)
    finally:
        events.unpersist()


def process_batch(events, bid, started):
    end = events.agg(F.max("offset"), F.min("timestamp")).first()
    if end[0] is None:
        return
    raw_events = events.selectExpr(
        "cast(value as string) raw",
        "timestamp received",
        "topic",
        "offset",
        "partition",
        "concat(topic,':',partition,':',offset) event_id",
    )
    bronze = merge(raw_events, "bronze_stream", "event_id")
    print("bronze_s", time.time() - started)
    from ml.model import NAME, MlflowClient

    active = MlflowClient().get_model_version_by_alias(NAME, "active")
    if active.tags["dataset"] != META["sha256"]:
        raise ValueError("dataset incompatible")
    ready = all(
        exists(n) for n in ("gold_fraud_predictions", "gold_rollup", "silver_batch")
    )
    if ready:
        with db() as conn, conn.cursor() as cur:
            cur.execute("select distinct model_version from serving.fact_transactions")
            ready = cur.fetchall() == [(str(active.version),)]
    if not ready and os.getenv("POSTGRES_USER") == "bg_stream":
        raise RuntimeError(
            "Publish active model with the job service before resuming streaming"
        )
    if ready:
        from incremental import refresh

        silver = clean(raw_events, "stream", incremental=True)
        refresh(sys.modules[__name__], raw_events, bronze, silver, active)
        emit_scores(raw_events, read("gold_fraud_predictions"))
    else:
        clean(bronze, "stream")
        gold()
        serve(raw_events)

    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "insert into serving.metrics(metric,value) values ('offset',%s),('duration',%s),('latency',extract(epoch from now()-%s::timestamptz))",
            (end[0] + 1, time.time() - started, end[1]),
        )
    print("processed", bid, time.time() - started)


def stream(once):
    reader = (
        s.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions.raw")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50000)
        .load()
    )
    writer = reader.writeStream.foreachBatch(consume).option(
        "checkpointLocation", ROOT + "checkpoint"
    )
    query = (
        writer.trigger(availableNow=True)
        if once
        else writer.trigger(processingTime="5 seconds")
    ).start()
    try:
        while query.isActive:
            with db() as conn, conn.cursor() as cur:
                cur.execute(
                    "insert into serving.metrics(metric,value) values ('spark_heartbeat',1)"
                )
            query.awaitTermination(20)
        if query.exception():
            raise query.exception()
    except Exception:
        with db() as conn, conn.cursor() as cur:
            cur.execute(
                "insert into serving.metrics(metric,value) values ('processing_errors',1)"
            )
        raise


def run(mode):
    if mode == "batch":
        clean(raw(), "batch")
        gold()
    elif mode == "resume":
        clean(read("bronze_batch"), "batch")
        gold()
    elif mode in ["stream", "once"]:
        stream(mode == "once")
    elif mode == "counts":
        for name in [
            "bronze_batch",
            "bronze_stream",
            "silver_batch",
            "silver_stream",
            "gold_transactions",
            "gold_fraud_predictions",
            "gold_fraud_alerts",
        ]:
            if exists(name):
                print(name, read(name).count())
    elif mode == "verify":
        tx = read("gold_transactions")
        summary = tx.agg(
            F.count("*"),
            F.countDistinct("transaction_id"),
            F.sum("amount"),
            F.sum("isFraud"),
        ).first()
        print("Gold", summary)
        from decimal import Decimal

        assert tuple(summary) == (
            META["rows"],
            META["rows"],
            Decimal(META["amount"]),
            META["frauds"],
        )
        assert read("gold_ml_features").count() == META["rows"]
        print("Verified", SOURCE, META["sha256"])
    else:
        dispatch(mode)


def serve(events=None, archive=False):
    from serving import sync

    from ml.model import infer

    pred = save(infer(read("gold_ml_features"), META), "gold_fraud_predictions")
    save(pred.filter("prediction=1"), "gold_fraud_alerts")
    sync(s, read, save, exists, META, archive=archive)
    if events is not None:
        emit_scores(events, pred)


def emit_scores(events, pred):
    ids = events.select(
        F.get_json_object("raw", "$.after.transaction_id").alias("transaction_id")
    ).distinct()
    msg = pred.join(ids, "transaction_id").join(
        read("silver_stream").select(
            "transaction_id",
            "business_time",
            "ingested",
            "amount",
            "type",
            "source",
        ),
        "transaction_id",
    )
    msg.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        publish(msg, "scored")
        publish(msg.filter("prediction=1"), "alerts")
    finally:
        msg.unpersist()


def dispatch(mode):
    from ml import model

    if mode == "train":
        model.train(read, META)
    elif mode == "promote":
        model.promote()
    elif mode == "rollback":
        model.promote("previous")
    elif mode == "serve":
        serve()
    elif mode == "archive":
        serve(archive=True)
    else:
        raise ValueError(mode)


if __name__ == "__main__":
    run(sys.argv[1])
    s.stop()
