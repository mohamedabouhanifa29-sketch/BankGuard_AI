import json
import os
import sys
import time
from functools import lru_cache


from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from ingestion.cdc import SOURCE, TOPICS, db
from ingestion.data import FIELDS, TYPES

BOOT = time.monotonic()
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
    .config("spark.sql.shuffle.partitions", "48" if SOURCE == "paysim" else "1")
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
    from ingestion.bronze import blocks
    from pathlib import Path

    digest = META["sha256"]
    path = Path("data/samples/test.csv" if SOURCE == "test" else "data/raw/paysim.csv")
    manual = Path("data/raw") / (digest + ".csv")
    if manual.exists():
        path = manual
    # One executor reads the file sequentially. No full CSV collected on driver.
    filename = str(path.resolve())
    chunks = s.sparkContext.parallelize([filename], 1).flatMap(
        lambda file: blocks(file, digest)
    )
    original = s.createDataFrame(chunks, "sha256 string, block_index long, payload binary")
    original = original.withColumn("topic", F.lit(str(path))).withColumn(
        "received", F.current_timestamp()
    ).withColumn("block_id", F.concat_ws(":", "sha256", "block_index"))
    merge(original, "bronze_csv_original", "block_id")

    lines = s.read.text(f"data/ready/{SOURCE}.csv").filter(
        "not startswith(value,'transaction_id,')"
    )
    return save(
        lines.selectExpr(
            "value as raw",
            "current_timestamp() as received",
            f"'csv:{SOURCE}' as topic",
            "cast(null as bigint) as offset",
            "cast(null as int) as partition",
            "split(value,',')[0] as event_id",
        ),
        "bronze_batch",
    )


@lru_cache(maxsize=1)
def quality_definition():
    import great_expectations as gx

    ctx = gx.get_context(mode="ephemeral")
    asset = ctx.data_sources.add_pandas(name="qualite").add_dataframe_asset(
        name="motifs"
    )
    return asset.add_batch_definition_whole_dataframe("controle")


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
    if layer == "stream" and SOURCE == "test":
        checks["identité"] = checks["identité"] | (
            (F.col("source") == "live")
            & F.col("isFraud").isNull()
            & F.col("isFlaggedFraud").isNull()
            & F.col("transaction_id").rlike("^live-[0-9a-f]{32}$")
        )
    if layer == "stream":
        checks["origine"] = F.col("source").isin(SOURCE, "live")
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
    required = [
        "transaction_id",
        "step",
        "amount",
        "type",
        "nameOrig",
        "nameDest",
        "oldbalanceOrg",
        "newbalanceOrig",
        "oldbalanceDest",
        "newbalanceDest",
        "ingested",
    ]
    missing = sum(F.col(col).isNull().cast("int") for col in required)
    groups = (
        parsed.groupBy("reason")
        .agg(F.count("*").alias("count"), F.sum(missing).alias("missing"),
             F.min("step").alias("first_step"), F.max("step").alias("last_step"),
             F.min("amount").cast("double").alias("min_amount"),
             F.collect_set(F.when(F.col('reason') == '', F.col('type'))).alias('types'))
        .collect()
    )
    import great_expectations as gx
    import pandas as pd

    batch = quality_definition().get_batch(
        batch_parameters={"dataframe": pd.DataFrame({"reason": [x["reason"] for x in groups]})}
    )
    result = batch.validate(
        gx.expectations.ExpectColumnValuesToBeInSet(column="reason", value_set=[""])
    )
    # Check the full accepted population via per-reason aggregates.
    # Invalid rows remain available for quarantine and DLQ.
    clean_groups = [r.asDict() for r in groups if r["reason"] == ""]
    if not clean_groups and layer == "batch":
        raise ValueError("Aucune ligne batch admissible. Silver et Gold conservés.")
    if clean_groups:
        accepted = quality_definition().get_batch(
            batch_parameters={"dataframe": pd.DataFrame(clean_groups).drop(columns=['types'])}
        )
        types_batch = quality_definition().get_batch(
            batch_parameters={"dataframe": pd.DataFrame({"type": clean_groups[0]["types"]})}
        )
        if not types_batch.validate(
            gx.expectations.ExpectColumnValuesToBeInSet(column="type", value_set=list(TYPES))
        ).success:
            raise ValueError("GX : catégorie non autorisée")
        for rule in (
            gx.expectations.ExpectColumnValuesToBeBetween(column="missing", min_value=0, max_value=0),
            gx.expectations.ExpectColumnValuesToBeBetween(column="count", min_value=1),
            gx.expectations.ExpectColumnValuesToBeBetween(column="first_step", min_value=1),
            gx.expectations.ExpectColumnValuesToBeBetween(column="last_step", max_value=743),
            gx.expectations.ExpectColumnValuesToBeBetween(column="min_amount", min_value=0),
        ):
            if not accepted.validate(rule).success:
                raise ValueError("GX : agrégats Silver invalides")
    print("GX", result.success, [(r["reason"], r["count"]) for r in groups])
    if incremental:
        measures = [
            ("gx_success", int(result.success)),
            ("gx_missing", sum(x["missing"] for x in groups)),
            ("gx_checked", sum(x["count"] for x in groups)),
            ("gx_rejected", sum(x["count"] for x in groups if x["reason"])),
        ]
        measures.extend(
            (
                "gx_reason_" + key,
                sum(x["count"] for x in groups if key in x["reason"].split(",")),
            )
            for key in checks
        )
        with db() as conn, conn.cursor() as cur:
            cur.executemany(
                "insert into serving.metrics(metric,value) values (%s,%s)", measures
            )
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
        "business_time",
        F.when(F.col("source") == "live", F.date_trunc("hour", "ingested")).otherwise(
            F.expr("timestamp'2000-01-01' + (step-1)*interval 1 hour")
        ),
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
    # Separate table keeps existing Bronze/Silver schemas and checkpoints compatible.
    envelopes = events.selectExpr(
        "topic", "partition", "offset", "timestamp", "timestampType",
        "key", "value", "headers", "current_timestamp() as ingested_at",
        "concat(topic,':',partition,':',offset) event_id",
    )
    merge(envelopes, "bronze_kafka_original", "event_id")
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

        stamp = time.monotonic()
        silver = clean(raw_events, "stream", incremental=True)
        print("phase silver_gx", time.monotonic() - stamp, flush=True)
        refresh(sys.modules[__name__], raw_events, bronze, silver, active)
        stamp = time.monotonic()
        emit_scores(raw_events, read("gold_fraud_predictions"))
        print("phase kafka_out", time.monotonic() - stamp, flush=True)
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
        .option("includeHeaders", "true")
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
    print("phase startup", time.monotonic() - BOOT, flush=True)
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
        original = tx.filter(F.col("source") == SOURCE)
        summary = original.agg(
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
        count = tx.count()
        assert tx.select("transaction_id").distinct().count() == count
        assert read("gold_ml_features").count() == count
        assert tx.filter(F.col("source") == "live").count() + META["rows"] == count
        expected = read("silver_batch").select("transaction_id", "amount", "source")
        if exists("silver_stream"):
            extra = read("silver_stream").select(*expected.columns)
            expected = expected.unionByName(
                extra.join(expected.select("transaction_id"), "transaction_id", "left_anti")
            )
        actual = tx.select(*expected.columns)
        if expected.exceptAll(actual).take(1) or actual.exceptAll(expected).take(1):
            raise ValueError("Réconciliation Silver / Gold incorrecte")
        if exists("bronze_csv_original"):
            import hashlib
            checksum = hashlib.sha256()
            chunks = read("bronze_csv_original").filter(F.col("sha256") == META["sha256"])
            for index, row in enumerate(chunks.orderBy("block_index").toLocalIterator()):
                if row.block_index != index:
                    raise ValueError("Séquence Bronze incomplète")
                checksum.update(row.payload)
            if checksum.hexdigest() != META["sha256"]:
                raise ValueError("Empreinte Bronze incorrecte")
        if exists("bronze_kafka_original"):
            envelopes = read("bronze_kafka_original")
            if envelopes.join(read("bronze_stream"), "event_id", "left_anti").take(1):
                raise ValueError("Enveloppe Kafka sans ligne Bronze")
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
