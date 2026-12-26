"""Apply after first full publication. Passwords come only from the job environment."""

import os
from psycopg2 import sql
from ingestion.cdc import db

KEYS = dict(
    dim_account="account",
    dim_time="business_time",
    dim_transaction_type="type",
    dim_risk_level="risk_level",
    gold_hourly_statistics="business_time",
    gold_daily_statistics="business_date",
    gold_account_risk="account",
    gold_transaction_types="type",
    gold_cube="type,risk_level",
    gold_rollup="business_date,type",
    gold_data_quality_metrics="layer",
)


def apply():
    with db() as conn, conn.cursor() as cur:
        cur.execute("select pg_advisory_xact_lock(42011)")
        for role in ("bg_monitor", "bg_stream", "bg_ingest", "bg_grafana", "bg_cdc"):
            password = os.environ[role.upper() + "_PASSWORD"]
            assert len(password) >= 24
            cur.execute("select 1 from pg_roles where rolname=%s", (role,))
            if not cur.fetchone():
                cur.execute(sql.SQL("create role {}").format(sql.Identifier(role)))
            cur.execute(
                sql.SQL(
                    "alter role {} login nosuperuser nocreatedb nocreaterole {} password %s"
                ).format(
                    sql.Identifier(role),
                    sql.SQL("replication" if role == "bg_cdc" else "noreplication"),
                ),
                (password,),
            )
        cur.execute("alter role analyst password %s", (os.environ["BI_PASSWORD"],))
        cur.execute("revoke create on schema public from public")
        cur.execute("revoke all on public.events from public")
        cur.execute("revoke all on schema serving from public")
        cur.execute("revoke all on all tables in schema serving from public")
        cur.execute("grant usage on schema serving to bg_monitor,bg_stream,bg_grafana")
        cur.execute("grant select on serving.metrics to bg_grafana,bg_monitor")
        cur.execute("grant insert on serving.metrics to bg_monitor,bg_stream")
        cur.execute("grant insert on public.events to bg_ingest")
        cur.execute("grant select on public.events to bg_cdc")
        cur.execute("grant select,insert on serving.quality_history to bg_stream")
        cur.execute(
            "grant select,insert,update on serving.fact_transactions to bg_stream"
        )
        cur.execute("grant select on serving.alerts to bg_stream")
        for table, keys in KEYS.items():
            cur.execute(
                f"create unique index if not exists inc_{table} on serving.{table} ({keys}) nulls not distinct"
            )
            cur.execute(f"grant select,insert,update on serving.{table} to bg_stream")
        cur.execute("select name from serving.catalog")
        for (name,) in cur.fetchall():
            cur.execute(
                "update serving.catalog set lineage=%s, updated=now() where name=%s",
                (lineage(name), name),
            )


def lineage(name):
    prefix = "paysim." if name.startswith("paysim.") else ""
    table = name.removeprefix(prefix)
    upstream = {
        "bronze_batch": "prepared CSV + reception timestamp",
        "bronze_csv_original": "CSV -> blocs binaires ordonnés par SHA256 et index",
        "bronze_kafka_original": "Kafka -> clé, valeur, en-têtes, partition, offset, horodatages",
        "bronze_stream": "public.events -> Debezium bankguard -> transactions.raw",
        "silver_batch": "bronze_batch -> clean/GX -> transaction_id",
        "silver_stream": "bronze_stream -> clean/GX -> transaction_id",
        "quarantine_batch": "bronze_batch -> invalid reason",
        "quarantine_stream": "bronze_stream -> invalid reason -> transactions.dlq",
        "gold_transactions": "silver_batch UNION silver_stream LEFT ANTI silver_batch",
        "gold_ml_features": "gold_transactions -> spark/sql/features.sql",
        "gold_fraud_predictions": "gold_ml_features + MLflow active",
        "gold_fraud_alerts": "gold_fraud_predictions WHERE prediction=1",
        "fact_transactions": "gold_transactions JOIN gold_fraud_predictions USING transaction_id",
        "gold_data_quality_metrics": "quality_batch"
        if prefix
        else "quality_batch + quality_stream",
        "dim_account": "fact_transactions.account UNION fact_transactions.destination",
        "dim_time": "fact_transactions.business_time",
        "dim_transaction_type": "fact_transactions.type",
        "dim_risk_level": "fact_transactions.risk_level",
    }
    source = upstream.get(table)
    if not source:
        source = "fact_transactions -> spark/sql/analytics.sql GROUP BY " + KEYS[table]
    if table == "gold_cube":
        source = "fact_transactions -> CUBE(type,risk_level)"
    if table == "gold_rollup":
        source = "fact_transactions -> ROLLUP(business_date,type)"
    return prefix + source + " -> " + name


if __name__ == "__main__":
    apply()
