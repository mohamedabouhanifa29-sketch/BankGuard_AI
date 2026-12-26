"""Campagne destructive interdite. Seuls des messages synthétiques sont ajoutés."""

import os
import subprocess
import time

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_SCENARIO") != "1", reason="Démonstration Docker explicite"
)


def compose(*args):
    return subprocess.run(
        ["docker", "compose", *args],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf8",
        errors="replace",
    ).stdout


def sql(statement):
    return compose(
        "exec", "-T", "db", "psql", "-At", "-U", "postgres", "-c", statement
    ).strip()


def test_recovery():
    assert (
        sql("select count(*) from serving.fact_transactions where source='test'")
        == "1200"
    )
    assert "stream" not in compose("ps", "--services", "--status", "running").split()
    ref = "select count(*),count(distinct transaction_id),sum(prediction),sum(amount) from serving.fact_transactions"
    before = sql(ref)
    assert before.split("|")[0] == before.split("|")[1]
    compose("restart", "connect")
    compose("up", "-d", "--wait", "connect")
    compose("run", "--rm", "job", "ingestion/cdc.py")
    rejected = "select coalesce(sum(rejected),0) from serving.gold_data_quality_metrics where layer='stream'"
    original = int(sql(rejected))
    sql("insert into events values (gen_random_uuid(),'invalid','{}')")
    for rate in (10, 100, 500):
        compose("run", "--rm", "job", "ingestion/cdc.py", str(rate), "20")
        time.sleep(5)
        compose("run", "--rm", "job", "spark/main.py", "once")
        assert sql(ref) == before
    assert int(sql(rejected)) == original + 1
    compose("run", "--rm", "job", "spark/main.py", "verify")
    compose(
        "run",
        "--rm",
        "-e",
        "INTEGRATION=1",
        "job",
        "-m",
        "pytest",
        "tests/test_live.py",
    )
