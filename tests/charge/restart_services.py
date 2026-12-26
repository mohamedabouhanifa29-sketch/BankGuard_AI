"""Explicit maintenance test. Restarts only named BankGuard containers."""

import subprocess as sp
import time
import sys


def docker(*args):
    return sp.check_output(["docker", *args], text=True).strip()


def sql(q):
    return docker("exec", "bankguard-db-1", "psql", "-At", "-U", "postgres", "-c", q)


def check():
    print(
        sql(
            "select count(*),count(distinct transaction_id),sum(amount),sum(prediction) from serving.fact_transactions"
        )
    )
    print(
        "commit",
        max(
            map(
                int,
                docker(
                    "exec", "bankguard-stream-1", "ls", "/lake/test/checkpoint/commits"
                ).split(),
            )
        ),
    )


def wait(test):
    for _ in range(240):
        if test():
            return
        time.sleep(2)
    raise TimeoutError


check()
start_offset = float(
    sql("select max(value) from serving.metrics where metric='offset'")
)
assert (
    sql("select value from serving.metrics where metric='lag' order by ts desc limit 1")
    == "0"
)
assert sql("select distinct source from serving.fact_transactions") == "test"
names = [
    "bankguard-" + n + "-1"
    for n in ("stream", "monitor", "connect", "grafana", "superset", "mlflow")
]
start = time.monotonic()
docker("stop", *names)
docker("restart", "bankguard-db-1", "bankguard-kafka-1")
wait(
    lambda: all(
        docker("inspect", "-f", "{{.State.Health.Status}}", n) == "healthy"
        for n in ["bankguard-db-1", "bankguard-kafka-1"]
    )
)
print("infra", time.monotonic() - start)
docker("start", *names)
wait(
    lambda: sql(
        "select active from pg_replication_slots where slot_name='bankguard_live'"
    )
    == "t"
)
print("slot", time.monotonic() - start)
docker(
    "compose", "run", "--rm", "--no-deps", "-T", "job", "ingestion/cdc.py", "10", "20"
)
wait(
    lambda: float(sql("select max(value) from serving.metrics where metric='offset'"))
    >= start_offset + 20
)
print("offset", time.monotonic() - start)
wait(
    lambda: docker("inspect", "-f", "{{.State.Health.Status}}", "bankguard-superset-1")
    == "healthy"
)
sp.run([sys.executable, "tests/interfaces/interfaces.py", "superset", "grafana"], check=True)
print("bi", time.monotonic() - start)
check()
print(sql("select * from serving.gold_data_quality_metrics where layer='stream'"))
