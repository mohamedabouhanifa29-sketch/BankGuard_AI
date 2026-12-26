import csv
import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from itertools import islice

import psycopg2
import requests
from kafka.admin import KafkaAdminClient, NewTopic
from psycopg2.extras import execute_values

API = "http://connect:8083/connectors/bankguard"
SOURCE = os.getenv("SOURCE", "test")
ARCHIVE_REPLAY = os.getenv("ARCHIVE_REPLAY") == "1"
if ARCHIVE_REPLAY:
    if SOURCE != "paysim":
        raise ValueError("Le rejeu archive exige PaySim")
    API += "-paysim"
TOPICS = "paysim." if ARCHIVE_REPLAY else "transactions."
TABLE = "paysim_events" if ARCHIVE_REPLAY else "events"


def db(writer=False):
    limited = writer and not ARCHIVE_REPLAY and os.getenv("BG_INGEST_PASSWORD")
    return psycopg2.connect(
        host="db",
        user="bg_ingest" if limited else os.getenv("POSTGRES_USER", "postgres"),
        password=os.environ["BG_INGEST_PASSWORD" if limited else "POSTGRES_PASSWORD"],
        dbname="postgres",
        connect_timeout=5,
    )


def status():
    result = requests.get(API + "/status", timeout=8).json()
    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "select active and wal_status in ('reserved','extended') from pg_replication_slots where slot_name=%s",
            ("bankguard_paysim" if ARCHIVE_REPLAY else "bankguard_live",),
        )
        if cur.fetchone() != (True,):
            return False
    return (
        result.get("connector", {}).get("state") == "RUNNING"
        and bool(result.get("tasks"))
        and all(t["state"] == "RUNNING" for t in result["tasks"])
    )


def configure():
    admin = KafkaAdminClient(bootstrap_servers="kafka:9092")
    existing = admin.list_topics()
    for suffix in ["raw", "scored", "alerts", "dlq"]:
        topic = TOPICS + suffix
        if topic not in existing:
            admin.create_topics([NewTopic(topic, 1, 1)])
    admin.close()
    config = json.load(open("debezium/config.json"))
    if ARCHIVE_REPLAY:
        with db() as conn, conn.cursor() as cur:
            cur.execute(
                "create table if not exists public.paysim_events (like public.events including all)"
            )
            cur.execute("select 1 from pg_publication where pubname='bankguard_paysim'")
            if not cur.fetchone():
                cur.execute(
                    "create publication bankguard_paysim for table public.paysim_events"
                )
        config.update(
            {
                "slot.name": "bankguard_paysim",
                "publication.name": "bankguard_paysim",
                "topic.prefix": "bgps",
                "table.include.list": "public.paysim_events",
                "transforms.route.regex": r"bgps\.public\.paysim_events",
                "transforms.route.replacement": "paysim.raw",
            }
        )
    config["database.password"] = os.environ["POSTGRES_PASSWORD"]
    if not ARCHIVE_REPLAY and os.getenv("BG_CDC_PASSWORD"):
        config.update(
            {
                "database.user": "bg_cdc",
                "database.password": os.environ["BG_CDC_PASSWORD"],
            }
        )
    requests.put(API + "/config", json=config, timeout=60).raise_for_status()
    for i in range(45):
        if status():
            print("CDC RUNNING")
            return
        time.sleep(2)
    raise RuntimeError("CDC indisponible")


def replay(rate, limit, offset=0, cancelled=None, progress=None):
    assert 0 < rate <= 10000 and limit > 0
    batch = max(1, rate // 10)
    start = time.monotonic()
    with open(f"data/ready/{SOURCE}.csv") as f:
        rows = islice(csv.DictReader(f), offset, offset + limit)
        conn = None
        n = 0
        while chunk := list(islice(rows, batch)):
            if cancelled and cancelled():
                raise KeyboardInterrupt
            values = []
            for r in chunk:
                r.pop("isFraud")
                r.pop("isFlaggedFraud")
                r.update(
                    source=SOURCE,
                    business_time=(
                        datetime(2000, 1, 1, tzinfo=timezone.utc)
                        + timedelta(hours=int(r["step"]) - 1)
                    ).isoformat(),
                    ingested=datetime.now(timezone.utc).isoformat(),
                )
                values.append((str(uuid.uuid4()), r["transaction_id"], json.dumps(r)))
            for attempt in range(6):
                try:
                    if conn is None:
                        conn = db(writer=True)
                    with conn, conn.cursor() as c:
                        execute_values(
                            c,
                            f"insert into {TABLE} values %s on conflict do nothing",
                            values,
                        )
                    break
                except psycopg2.OperationalError:
                    if attempt == 5:
                        raise
                    conn = None
                    time.sleep(2**attempt)
            n += len(chunk)
            if progress:
                progress(n)
            time.sleep(max(0, start + n / rate - time.monotonic()))
        print("events", n, "elapsed", time.monotonic() - start)
        if n != limit:
            raise ValueError("source épuisée")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        configure()
    elif sys.argv[1] == "check":
        if not status():
            raise SystemExit(1)
    else:
        replay(*map(int, sys.argv[1:]))
