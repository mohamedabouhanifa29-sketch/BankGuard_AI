import json
from psycopg2.extras import execute_values
import os
import tempfile
from pathlib import Path

from pyspark import StorageLevel

from ingestion.cdc import SOURCE, db
from scripts.provision import lineage


def facts(read):
    fact = (
        read("gold_transactions")
        .join(read("gold_fraud_predictions"), "transaction_id")
        .selectExpr(
            "transaction_id",
            "business_time",
            "type",
            "nameOrig account",
            "nameDest destination",
            "amount",
            "isFraud confirmed",
            "prediction",
            "risk_level",
            "fraud_probability",
            "model_version",
            "prediction_timestamp",
            "source",
        )
    )
    return fact


def sync(s, read, save, exists, meta, archive=False):
    tables = {}
    fact = facts(read)
    if SOURCE == "paysim":
        fact = fact.persist(StorageLevel.DISK_ONLY)
    else:
        fact = fact.persist(StorageLevel.MEMORY_AND_DISK)
    fact.createOrReplaceTempView("fact")
    tables["fact_transactions"] = fact
    tables["dim_account"] = (
        fact.select("account").union(fact.select("destination")).distinct()
    )
    tables["dim_time"] = fact.selectExpr(
        "business_time",
        "hour(business_time) as hour_of_day",
        "date(business_time) as business_date",
    ).distinct()
    tables["dim_transaction_type"] = fact.select("type").distinct()
    tables["dim_risk_level"] = fact.select("risk_level").distinct()
    names = [
        "hourly_statistics",
        "daily_statistics",
        "transaction_types",
        "account_risk",
        "cube",
        "rollup",
    ]
    for name, sql in zip(
        names, open("spark/sql/analytics.sql").read().split(";"), strict=True
    ):
        key = "gold_" + name
        tables[key] = save(s.sql(sql), key)
    tables["gold_data_quality_metrics"] = read("gold_data_quality_metrics")
    if archive:
        if SOURCE != "paysim":
            raise ValueError("Archive réservée à PaySim")
        publish_archive(tables, meta)
        fact.unpersist()
        return
    with db() as conn, conn.cursor() as c:
        c.execute("select pg_advisory_xact_lock(42011)")
        # Finish Spark actions before taking exclusive locks on BI tables.
        direct = {}
        for name, df in tables.items():
            if SOURCE == "test" and meta["rows"] <= 10000:
                c.execute(
                    "select column_name from information_schema.columns where table_schema='serving' and table_name=%s order by ordinal_position",
                    (name,),
                )
                if [row[0] for row in c.fetchall()] == df.columns:
                    rows = df.take(20001)
                    if len(rows) <= 20000:
                        direct[name] = rows
                        continue
            print("Postgres", name)
            stage = "public.stage_" + name
            (
                df.write.jdbc(
                    "jdbc:postgresql://db:5432/postgres",
                    stage,
                    "overwrite",
                    properties={
                        "user": "postgres",
                        "password": os.environ["POSTGRES_PASSWORD"],
                        "driver": "org.postgresql.Driver",
                        "batchsize": "5000",
                        "reWriteBatchedInserts": "true",
                    },
                )
            )
        for name in tables:
            if name in direct:
                c.execute(f"truncate serving.{name}")
                if direct[name]:
                    execute_values(
                        c,
                        f"insert into serving.{name} values %s",
                        direct[name],
                        page_size=1000,
                    )
                continue
            stage = "public.stage_" + name
            c.execute(f"create table if not exists serving.{name} (like {stage})")
            c.execute(f"truncate serving.{name}")
            c.execute(f"insert into serving.{name} select * from {stage}")
        c.execute(
            "create unique index if not exists tx_unique on serving.fact_transactions(transaction_id)"
        )
        c.execute(
            "create or replace view serving.alerts as select * from serving.fact_transactions where prediction=1"
        )
        c.execute(
            "create table if not exists serving.quality_history as select * from serving.gold_data_quality_metrics with no data"
        )
        c.execute(
            "insert into serving.quality_history select * from serving.gold_data_quality_metrics except select * from serving.quality_history"
        )
        c.execute(
            "select count(*),count(distinct transaction_id),sum(amount),sum(prediction),sum(confirmed) from serving.fact_transactions"
        )
        print("KPI", c.fetchone())
        for n in [
            "bronze_csv_original",
            "bronze_kafka_original",
            "bronze_batch",
            "bronze_stream",
            "silver_batch",
            "silver_stream",
            "gold_transactions",
            "gold_ml_features",
            "gold_fraud_predictions",
            "gold_fraud_alerts",
            "quarantine_batch",
            "quarantine_stream",
        ]:
            if exists(n):
                tables[n] = read(n)
        for n, df in tables.items():
            desc = {
                "fact_transactions": "Opérations et scores, une ligne par identifiant",
                "gold_ml_features": "Variables disponibles avant exécution",
                "gold_fraud_alerts": "Alertes à examiner",
                "gold_fraud_predictions": "Scores du modèle actif",
            }.get(n, n.replace("_", " "))
            c.execute(
                """insert into serving.catalog values (%s,%s,%s,%s,'Equipe BankGuard',now(),%s,%s,%s)
            on conflict(name) do update set updated=now(),lineage=excluded.lineage,columns_json=excluded.columns_json,source=excluded.source""",
                (
                    n,
                    desc,
                    json.dumps(df.dtypes),
                    SOURCE,
                    "brut restreint"
                    if n.startswith(("bronze", "quarantine"))
                    else "synthétique pseudonymisé",
                    "Identité, montant, temps, type, soldes, comptes",
                    lineage(n),
                ),
            )
        c.execute(
            "insert into serving.metrics(metric,value) select 'predictions',count(*) from serving.fact_transactions union all select 'alerts',count(*) from serving.alerts"
        )
    fact.unpersist()


def publish_archive(tables, meta):
    """Snapshot SQL isolé pour conserver la démo test sur le même poste."""
    from decimal import Decimal

    with db() as conn, conn.cursor() as c:
        c.execute("select pg_advisory_xact_lock(42012)")
        c.execute("create schema if not exists paysim")
        c.execute("grant usage on schema paysim to analyst")
        # Finish Spark actions before taking exclusive locks on BI tables.
        direct = {}
        for name, df in tables.items():
            if SOURCE == "test" and meta["rows"] <= 10000:
                c.execute(
                    "select column_name from information_schema.columns where table_schema='serving' and table_name=%s order by ordinal_position",
                    (name,),
                )
                if [row[0] for row in c.fetchall()] == df.columns:
                    rows = df.take(20001)
                    if len(rows) <= 20000:
                        direct[name] = rows
                        continue
            print("COPY", name, flush=True)
            stage = "public.schema_paysim_" + name
            df.limit(0).write.jdbc(
                "jdbc:postgresql://db:5432/postgres",
                stage,
                "overwrite",
                properties={
                    "user": "postgres",
                    "password": os.environ["POSTGRES_PASSWORD"],
                    "driver": "org.postgresql.Driver",
                },
            )
            c.execute(f"create table if not exists paysim.{name} (like {stage})")
            c.execute(f"truncate paysim.{name}")
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "export"
                df.write.option("timestampFormat", "yyyy-MM-dd HH:mm:ss.SSSSSS").csv(
                    str(path)
                )
                for part in path.glob("part-*.csv"):
                    with part.open("rb") as stream:
                        c.copy_expert(
                            f"COPY paysim.{name} FROM STDIN WITH (FORMAT CSV)", stream
                        )
            c.execute(
                """insert into serving.catalog values (%s,%s,%s,'paysim','Equipe BankGuard',now(),'synthétique pseudonymisé','Rapprochement total, labels et clés',%s)
                on conflict(name) do update set updated=now(),lineage=excluded.lineage,columns_json=excluded.columns_json""",
                (
                    "paysim." + name,
                    name.replace("_", " "),
                    json.dumps(df.dtypes),
                    lineage("paysim." + name),
                ),
            )
        c.execute(
            "create unique index if not exists paysim_tx_unique on paysim.fact_transactions(transaction_id)"
        )
        c.execute(
            "create or replace view paysim.alerts as select * from paysim.fact_transactions where prediction=1"
        )
        c.execute(Path("spark/sql/archive_views.sql").read_text())
        c.execute("grant select on all tables in schema paysim to analyst")
        c.execute(
            "select count(*),sum(amount),sum(confirmed),sum(prediction),count(fraud_probability) from paysim.fact_transactions"
        )
        result = c.fetchone()
        print("PaySim SQL", result)
        if (
            result[:3] != (meta["rows"], Decimal(meta["amount"]), meta["frauds"])
            or result[4] != meta["rows"]
        ):
            raise ValueError("Contrôle de réconciliation SQL")
