import subprocess as sp
import time
import requests
from pathlib import Path

env = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)


def sql(q):
    sp.run(
        [
            "docker",
            "exec",
            "bankguard-db-1",
            "psql",
            "-U",
            "postgres",
            "-d",
            "bg_rules",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            q,
        ],
        check=True,
    )


Path(".local").mkdir(exist_ok=True)
if (
    sp.check_output(
        [
            "docker",
            "exec",
            "bankguard-db-1",
            "psql",
            "-U",
            "postgres",
            "-Atc",
            "select count(*) from pg_database where datname='bg_rules'",
        ],
        text=True,
    ).strip()
    == "0"
):
    sp.run(
        ["docker", "exec", "bankguard-db-1", "createdb", "-U", "postgres", "bg_rules"],
        check=True,
    )
sql(
    "create schema if not exists serving;create table if not exists serving.metrics(ts timestamptz default now(),metric text,value float);grant usage on schema serving to analyst;grant select on serving.metrics to analyst"
)
f = Path(".local/ds.yml")
f.write_text(
    Path("grafana/provisioning/datasources/postgres.yml")
    .read_text()
    .replace("$METRICS_ROLE", "analyst")
    .replace("database: postgres", "database: bg_rules")
)
name = "bankguard-rules-audit"
sp.run(
    [
        "docker",
        "run",
        "-d",
        "--rm",
        "--name",
        name,
        "--network",
        "bankguard_default",
        "-p",
        "127.0.0.1:13001:3000",
        "-e",
        "GF_SECURITY_ADMIN_PASSWORD",
        "-e",
        "BI_PASSWORD",
        "-v",
        str(f.resolve()) + ":/etc/grafana/provisioning/datasources/ds.yaml:ro",
        "-v",
        str(Path("grafana/provisioning/alerting").resolve())
        + ":/etc/grafana/provisioning/alerting:ro",
        "grafana/grafana:11.6.3",
    ],
    env={
        **__import__("os").environ,
        "GF_SECURITY_ADMIN_PASSWORD": env["ADMIN_PASSWORD"],
        "BI_PASSWORD": env["BI_PASSWORD"],
    },
    check=True,
)
try:
    for target, v in [
        ("firing", [1500, 180, 0, 0, 1, 1]),
        ("inactive", [0, 2, 1, 1, 0, 0]),
    ]:
        values = ",".join(
            "('%s',%d)" % (k, x)
            for k, x in zip(
                ["lag", "latency", "connect", "spark", "errors", "processing_errors"], v
            )
        )
        for i in range(22):
            sql("insert into serving.metrics(metric,value) values " + values)
            time.sleep(13)
            try:
                r = requests.get(
                    "http://127.0.0.1:13001/api/prometheus/grafana/api/v1/rules",
                    auth=("admin", env["ADMIN_PASSWORD"]),
                    timeout=10,
                )
            except requests.RequestException:
                continue
            r.raise_for_status()
            states = {
                x["name"]: x["state"]
                for g in r.json()["data"]["groups"]
                for x in g["rules"]
            }
            print(target, states, flush=True)
            if len(states) == 6 and set(states.values()) == {target}:
                break
        else:
            raise AssertionError(target)
finally:
    sp.run(["docker", "logs", "--tail", "6", name])
    sp.run(["docker", "stop", name])
