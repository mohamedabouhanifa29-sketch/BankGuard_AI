"""Point d'entrée Windows, à exécuter avec Python 3.11 et requests."""

import os
from pathlib import Path
import re
import subprocess as sp
import sys
import time
import webbrowser
import uuid

import requests

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
DC = ["docker", "compose", "--profile", "full"]
SERVICES = "airflow connect db grafana kafka mlflow monitor stream superset worker console".split()
UI = "http://127.0.0.1:3001"
G = "http://127.0.0.1:13000"
S = "http://127.0.0.1:18088"
A = "http://127.0.0.1:18080"
M = "http://127.0.0.1:15000"


def run(*args, timeout=90):
    return sp.check_output(
        args, timeout=timeout, stderr=sp.DEVNULL, encoding="utf8", errors="replace"
    ).strip()


def dc(*args, **kwargs):
    return run(*DC, *args, **kwargs)


def sql(query):
    return dc("exec", "-T", "db", "psql", "-U", "postgres", "-Atqc", query)


def engine():
    return bool(run("docker", "info", "--format", "{{.ServerVersion}}", timeout=10))


def wait(label, check, seconds):
    end = time.monotonic() + seconds
    while True:
        try:
            if check():
                print(label, "OK", flush=True)
                return True
        except (sp.SubprocessError, OSError, ValueError, KeyError):
            pass
        if time.monotonic() >= end:
            print(label, "INDISPONIBLE", flush=True)
            return False
        time.sleep(4)


def get(url):
    r = requests.get(url, timeout=8)
    r.raise_for_status()
    return r


def metrics():
    return (
        sql("""with recent as (select distinct on(metric) metric,value
    from serving.metrics where ts>now()-interval '75 seconds'
    and ts >= pg_postmaster_start_time()
    and metric in ('spark_heartbeat','connect','mlflow','monitor','events')
    order by metric,ts desc)
    select count(*)=5 and bool_and(metric='events' or value=1) from recent""")
        == "t"
    )


def check(start):
    def airflow():
        data = get(A + "/health").json()
        return all(
            data[x]["status"] == "healthy" for x in ("metadatabase", "scheduler")
        )

    def registry():
        return all(
            get(
                M
                + "/api/2.0/mlflow/registered-models/alias?name=BankGuard-"
                + name
                + "&alias=active"
            ).json()["model_version"]["version"]
            == "1"
            for name in ("test", "paysim")
        )

    def worker():
        return (
            dc(
                "exec",
                "-T",
                "worker",
                "python",
                "-c",
                "import requests,os;print(requests.post('http://worker:8081/check',headers={'Authorization':os.getenv('WORKER_TOKEN') or os.environ['ADMIN_PASSWORD']},timeout=15).status_code)",
            )
            == "200"
        )

    checks = [
        (
            "Conteneurs",
            lambda: set(SERVICES)
            <= set(dc("ps", "--status", "running", "--services").split()),
        ),
        (
            "PostgreSQL",
            lambda: sql("select 1 from serving.fact_transactions limit 1") == "1",
        ),
        ("Grafana", lambda: get(G + "/api/health").json()["database"] == "ok"),
        ("MLflow et modèles", registry),
        ("Worker, Connect et slot CDC", worker),
        ("Airflow", airflow),
        ("Superset", lambda: get(S + "/health").text.strip() == "OK"),
        ("Kafka, Spark et collecte", metrics),
        (
            "Console BankGuard",
            lambda: get(UI + "/api/health").json()["ok"] == 1
            and 'id="root"' in get(UI).text,
        ),
    ]
    results = [wait(label, fn, 160 if start else 0) for label, fn in checks]
    if not all(results):
        return False
    password = dict(
        x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x
    )["ADMIN_PASSWORD"]

    def grafana():
        with requests.Session() as session:
            session.post(
                G + "/login", json=dict(user="admin", password=password), timeout=10
            ).raise_for_status()

            def api(path):
                return session.get(G + "/api/" + path, timeout=10).json()

            return (
                api("user")["isGrafanaAdmin"]
                and len(api("dashboards/uid/bankguard")["dashboard"]["panels"]) == 14
                and api("datasources/uid/bg/health")["status"] == "OK"
                and len(api("v1/provisioning/alert-rules")) >= 6
            )

    def superset():
        token = requests.post(
            S + "/api/v1/security/login",
            json=dict(username="admin", password=password, provider="db"),
            timeout=12,
        ).json()["access_token"]
        return all(
            requests.get(
                S + f"/api/v1/dashboard/bankguard-{i}",
                headers={"Authorization": "Bearer " + token},
                timeout=12,
            ).ok
            for i in range(1, 7)
        )

    return all(
        [
            wait("Compte admin Grafana et source SQL", grafana, 0),
            wait("Compte admin Superset et six tableaux", superset, 0),
        ]
    )


def diagnostic():
    report = ROOT / ".local" / "diagnostic.txt"
    report.parent.mkdir(exist_ok=True)
    with report.open("w", encoding="utf8") as out:

        def log(line):
            print(line)
            print(line, file=out)

        log(time.ctime())
        log(dc("ps", "-a", "--format", "{{.Service}} {{.Status}} {{.Ports}}"))
        ids = dc("ps", "-q").split()
        if ids:
            log(
                run(
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}} {{.CPUPerc}} {{.MemUsage}}",
                    *ids,
                )
            )
        log(run("docker", "info", "--format", "CPU {{.NCPU}} RAM {{.MemTotal}} octets"))
        if ids:
            log(
                run(
                    "docker",
                    "inspect",
                    "--format",
                    "{{.Name}} réseaux={{range $name,$net := .NetworkSettings.Networks}}{{$name}} {{end}} volumes={{range .Mounts}}{{.Name}} {{end}}",
                    *ids,
                )
            )
        import shutil

        log(f"Espace libre du projet {shutil.disk_usage(ROOT).free // (1024**3)} Gio")
        starts = {}
        if ids:
            for row in run(
                "docker",
                "inspect",
                "--format",
                '{{index .Config.Labels "com.docker.compose.service"}} {{.State.StartedAt}}',
                *ids,
            ).splitlines():
                name, started = row.split()
                starts[name] = started
        for service in SERVICES:
            if service not in starts:
                log(f"{service} arrêté")
                continue
            lines = dc(
                "logs",
                "--no-color",
                "--since",
                starts[service],
                "--tail",
                "500",
                service,
            )
            errors = sum(
                bool(re.search(r"(?i)\b(error|fatal|critical|exception)\b", line))
                for line in lines.splitlines()
                if not re.search(r"\blevel=(info|debug)\b", line)
            )
            log(
                f"{service} lignes d’erreur depuis le démarrage (500 dernières) {errors}"
            )
        log("État des slots CDC")
        log(sql("select slot_name,active,wal_status from pg_replication_slots"))
        log("Derniers indicateurs")
        log(
            sql(
                "select distinct on(metric) metric,value,ts from serving.metrics order by metric,ts desc"
            )
        )
        log(
            "Requêtes actives depuis plus de 10 s "
            + sql(
                "select count(*) from pg_stat_activity where backend_type='client backend' and state='active' and now()-query_start>interval '10 seconds'"
            )
        )


def main(action):
    if action == "start":
        if not (ROOT / ".env").is_file():
            print(
                "Fichier .env absent. Restaurer la configuration de cette installation."
            )
            return False
        if not wait("Docker", engine, 0):
            sp.Popen(
                [
                    str(
                        Path(os.environ["ProgramFiles"])
                        / "Docker/Docker/Docker Desktop.exe"
                    )
                ]
            )
            if not wait("Docker Desktop", engine, 240):
                return False
        web = ROOT / "console"
        index = web / "dist/index.html"
        if not index.exists() or any(
            f.stat().st_mtime > index.stat().st_mtime
            for f in web.iterdir()
            if f.suffix in (".ts", ".tsx", ".css", ".html", ".mjs", ".json")
        ):
            print("Préparation de la console avec Node.js…", flush=True)
            if not (web / "node_modules/.bin/vite.cmd").exists():
                run("npm.cmd", "--prefix", str(web), "ci", "--no-audit", timeout=600)
            run("npm.cmd", "--prefix", str(web), "run", "build", timeout=240)
        print("Démarrage de BankGuard…", flush=True)
        dc("up", "-d", "--no-build", *SERVICES, timeout=300)
        if not check(True):
            return False
        if "--no-browser" not in sys.argv:
            webbrowser.open_new_tab(UI)
    elif action == "stop":
        print("Attente de la fin des lots Kafka…", flush=True)
        running = dc("ps", "--status", "running", "--services").split()
        if {"db", "stream", "monitor", "worker", "kafka"} <= set(running):

            def caught_up():
                if sql("select pg_try_advisory_lock(42012)") != "t":
                    print("Simulation en cours, attente de sa fin…", flush=True)
                    return False
                return dc(
                    "exec",
                    "-T",
                    "worker",
                    "python",
                    "-c",
                    "from kafka import KafkaConsumer,TopicPartition; "
                    "k=KafkaConsumer(bootstrap_servers='kafka:9092',enable_auto_commit=False); "
                    "tp=TopicPartition('transactions.raw',0); print(k.end_offsets([tp])[tp])",
                ) == sql(
                    "select coalesce(max(value),0)::bigint from serving.metrics where metric='offset'"
                )

            if not wait("Rattrapage Spark", caught_up, 900):
                return False
        print("Arrêt de BankGuard…", flush=True)
        dc(
            "stop",
            "-t",
            "75",
            "console",
            "airflow",
            "worker",
            "monitor",
            "stream",
            "grafana",
            "superset",
            timeout=180,
        )
        dc("stop", "-t", "45", "connect", "mlflow", timeout=100)
        dc("stop", "-t", "45", "kafka", "db", timeout=100)
        for service in SERVICES:
            if (
                service in running
                and run(
                    "docker",
                    "inspect",
                    "-f",
                    "{{.State.ExitCode}}",
                    dc("ps", "-aq", service),
                )
                == "137"
            ):
                print("Arrêt forcé détecté", service)
                return False
        return not dc("ps", "--status", "running", "--services")
    elif action == "diagnostic":
        from contextlib import redirect_stdout
        from io import StringIO

        capture = StringIO()
        try:
            diagnostic()
            with redirect_stdout(capture):
                result = check(False)
            return result
        except sp.SubprocessError:
            capture.write(
                "Service Docker ou PostgreSQL inaccessible. Vérifier Docker Desktop.\n"
            )
            return False
        finally:
            report = ROOT / ".local" / "diagnostic.txt"
            with report.open("a", encoding="utf8") as out:
                out.write(capture.getvalue())
            print(capture.getvalue(), report)
    elif action in ("live", "replay"):

        def ask(prompt, default, maximum):
            while True:
                value = input(prompt).lstrip("\ufeff").strip() or str(default)
                if value.isdecimal() and len(value) <= 5 and 1 <= int(value) <= maximum:
                    return int(value)
                print(f"Saisir un entier entre 1 et {maximum}.")
                if not sys.stdin.isatty():
                    raise ValueError("Entrée numérique incorrecte")

        n = ask(
            "Nombre de transactions [20] ", 20, 1200 if action == "replay" else 10000
        )
        rate = ask("Transactions par seconde [10] ", 10, 500)
        marker = ".local/cancel-" + uuid.uuid4().hex
        try:
            return (
                sp.call(
                    DC
                    + [
                        "exec",
                        "-T",
                        "worker",
                        "python",
                        "-u",
                        "scripts/simulation.py",
                        action,
                        str(n),
                        str(rate),
                        marker,
                    ]
                )
                == 0
            )
        except KeyboardInterrupt:
            (ROOT / ".local").mkdir(exist_ok=True)
            (ROOT / marker).touch()
            print("Arrêt demandé. Les événements validés restent en traitement.")
            return False
    return True


if __name__ == "__main__":
    try:
        ok = main(sys.argv[1])
    except (Exception, KeyboardInterrupt) as exc:
        print("Interruption ou erreur", type(exc).__name__)
        ok = False
    print(
        "Opération terminée"
        if ok
        else "Échec. Consulter .local/diagnostic.txt et le guide."
    )
    sys.exit(int(not ok))
