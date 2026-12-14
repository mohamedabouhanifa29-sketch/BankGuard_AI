"""Verify logins and negative permissions in rolled-back transactions."""

import os
import psycopg2

checks = {
    "bg_monitor": (
        "select value from serving.metrics limit 1",
        "select * from public.events limit 0",
    ),
    "bg_stream": (
        "select amount from serving.fact_transactions limit 1",
        "delete from serving.fact_transactions where false",
    ),
    "bg_grafana": (
        "select value from serving.metrics limit 1",
        "select * from serving.fact_transactions limit 0",
    ),
    "bg_ingest": (
        "insert into public.events select null::uuid,null,null where false",
        "select * from public.events limit 0",
    ),
    "bg_cdc": (
        "select transaction_id from public.events limit 1",
        "update public.events set body='{}' where false",
    ),
    "analyst": (
        "select amount from serving.fact_transactions limit 1",
        "update serving.fact_transactions set amount=0 where false",
    ),
}

for role, (allowed, forbidden) in checks.items():
    secret = "BI_PASSWORD" if role == "analyst" else role.upper() + "_PASSWORD"
    conn = psycopg2.connect(
        host="db", dbname="postgres", user=role, password=os.environ[secret]
    )
    with conn.cursor() as c:
        c.execute(
            "select rolsuper,rolcreatedb,rolcreaterole,rolreplication from pg_roles where rolname=current_user"
        )
        assert c.fetchone() == (False, False, False, role == "bg_cdc")
        c.execute(allowed)
        try:
            c.execute(forbidden)
        except psycopg2.errors.InsufficientPrivilege:
            print(role, "allowed / denied OK")
        else:
            raise AssertionError(role)
    conn.rollback()
    conn.close()
