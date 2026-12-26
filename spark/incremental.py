"""Insert-only CDC. Recompute absolute values for affected groups on every retry."""

from pathlib import Path
import time
from pyspark.sql import functions as F
from psycopg2.extras import execute_values
from ingestion.cdc import db
from serving import facts

GROUPS = {
    "hourly_statistics": ("business_time",),
    "daily_statistics": ("business_date",),
    "transaction_types": ("type",),
    "account_risk": ("account",),
    "cube": ("type", "risk_level"),
    "rollup": ("business_date", "type"),
}


def replace_groups(app, frame, name, keys):
    frame.createOrReplaceTempView("changed_groups")
    match = " AND ".join(f"d.{k} <=> i.{k}" for k in keys)
    app.s.sql(
        f"MERGE INTO delta.`{app.ROOT}{name}` d USING changed_groups i ON {match} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def write_rows(cur, name, frame, keys):
    columns = frame.columns
    key = ",".join(keys)
    updates = ",".join(f"{c}=excluded.{c}" for c in columns if c not in keys)
    conflict = "update set " + updates if updates else "nothing"
    if cur.connection.info.user != "bg_stream":
        cur.execute(
            f"create unique index if not exists inc_{name} on serving.{name} ({key}) nulls not distinct"
        )
    execute_values(
        cur,
        f"insert into serving.{name} ({','.join(columns)}) values %s on conflict ({key}) do {conflict}",
        frame.coalesce(1).toLocalIterator(),
        page_size=500,
    )


def affected(app, fact, delta, name, query):
    keys = GROUPS[name]
    if name not in ("cube", "rollup"):
        fact.join(
            delta.select(*keys).distinct(), list(keys), "left_semi"
        ).createOrReplaceTempView("fact")
        return app.s.sql(query)
    # Null subtotals and the grand total must also be refreshed.
    levels = [keys, keys[:1], ()]
    if name == "cube":
        levels.append(keys[1:])
    total = None
    for level in levels:
        scope = (
            fact.join(delta.select(*level).distinct(), list(level), "left_semi")
            if level
            else fact
        )
        metrics = [F.count("*").alias("transactions"), F.sum("amount").alias("volume")]
        if name == "cube":
            metrics.append(F.sum("prediction").alias("alerts"))
        part = scope.groupBy(*level).agg(*metrics)
        for k in keys:
            if k not in level:
                part = part.withColumn(k, F.lit(None).cast(fact.schema[k].dataType))
        total = part if total is None else total.unionByName(part)
    return total


def refresh(app, events, bronze, silver, active):
    from ml.model import infer

    stamp = time.monotonic()

    def mark(label):
        nonlocal stamp
        print("phase", label, time.monotonic() - stamp, flush=True)
        stamp = time.monotonic()

    # Count committed rows, never add batch counts to mutable counters.
    total = bronze.count()
    valid = silver.count()
    rejected = app.read("quarantine_stream").count()
    q = app.s.createDataFrame(
        [
            (
                "stream",
                total,
                valid,
                rejected,
                total - valid - rejected,
                rejected / total,
            )
        ],
        "layer string,total long,valid long,rejected long,duplicates long,rejection_rate double",
    ).withColumn("updated", F.current_timestamp())
    app.save(q, "quality_stream")
    quality = app.read("quality_stream")
    replace_groups(app, quality, "gold_data_quality_metrics", ("layer",))
    mark("quality_delta")
    # The winning event is stable on retry, even after a partially committed MERGE.
    changed = (
        silver.join(F.broadcast(events.select("event_id")), "event_id", "left_semi")
        .join(
            app.read("silver_batch").select("transaction_id"),
            "transaction_id",
            "left_anti",
        )
        .cache()
    )
    cached = [changed]
    try:
        changes = {}
        if not changed.isEmpty():
            mark("joins")
            app.merge(changed, "gold_transactions", "transaction_id")
            changed.createOrReplaceTempView("transactions")
            features = app.s.sql(Path("spark/sql/features.sql").read_text())
            app.merge(features, "gold_ml_features", "transaction_id")
            mark("features_delta")
            pred = app.merge(
                infer(features, app.META, active),
                "gold_fraud_predictions",
                "transaction_id",
            )
            ids = changed.select("transaction_id")
            mark("inference_delta")
            app.merge(
                pred.join(ids, "transaction_id", "left_semi").filter("prediction=1"),
                "gold_fraud_alerts",
                "transaction_id",
            )
            base = (
                facts(app.read)
                .withColumn("business_date", F.to_date("business_time"))
                .cache()
            )
            delta = base.join(F.broadcast(ids), "transaction_id", "left_semi").cache()
            mark("alerts_delta")
            cached.extend([base, delta])
            changes.update(
                {
                    "fact_transactions": (
                        delta.drop("business_date"),
                        ("transaction_id",),
                    ),
                    "dim_account": (
                        delta.select("account")
                        .union(delta.select("destination"))
                        .distinct(),
                        ("account",),
                    ),
                    "dim_time": (
                        delta.selectExpr(
                            "business_time",
                            "hour(business_time) hour_of_day",
                            "business_date",
                        ).distinct(),
                        ("business_time",),
                    ),
                    "dim_transaction_type": (
                        delta.select("type").distinct(),
                        ("type",),
                    ),
                    "dim_risk_level": (
                        delta.select("risk_level").distinct(),
                        ("risk_level",),
                    ),
                }
            )
            for name, query in zip(
                GROUPS,
                Path("spark/sql/analytics.sql").read_text().split(";"),
                strict=True,
            ):
                frame = affected(app, base, delta, name, query).cache()
                cached.append(frame)
                replace_groups(app, frame, "gold_" + name, GROUPS[name])
                changes["gold_" + name] = (frame, GROUPS[name])
                mark(name)
        with db() as conn, conn.cursor() as c:
            c.execute("select pg_advisory_xact_lock(42011)")
            for name, (frame, keys) in changes.items():
                write_rows(c, name, frame, keys)
            write_rows(c, "gold_data_quality_metrics", quality, ("layer",))
            c.execute(
                "insert into serving.quality_history select q.* from serving.gold_data_quality_metrics q where not exists (select 1 from serving.quality_history h where (h.layer,h.total,h.valid,h.rejected)=(q.layer,q.total,q.valid,q.rejected))"
            )
            c.execute(
                "insert into serving.metrics(metric,value) select 'predictions',count(*) from serving.fact_transactions union all select 'alerts',count(*) from serving.alerts"
            )
        print("incremental", total, valid, rejected, len(changes), flush=True)
        mark("sql_publish")
    finally:
        for frame in cached:
            frame.unpersist()
