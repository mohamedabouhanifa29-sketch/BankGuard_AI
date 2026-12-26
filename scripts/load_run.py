import subprocess as sp
import time
import sys
import os

names = [
    "bankguard-" + s + "-1"
    for s in (
        "stream",
        "connect",
        "kafka",
        "db",
        "monitor",
        "superset",
        "grafana",
        "mlflow",
    )
]


def sample():
    rows = sp.check_output(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.CPUPerc}} {{.MemUsage}}",
            *names,
        ],
        text=True,
    ).splitlines()
    cpu = ram = 0
    for row in rows:
        p, m, *_ = row.split()
        cpu += float(p[:-1])
        ram += float(m[:-3]) * {"GiB": 1024, "MiB": 1, "KiB": 1 / 1024}.get(m[-3:], 0)
    return [round(cpu, 1), round(ram)]


for rate in map(int, sys.argv[1:]):
    p = sp.Popen(
        [
            "docker",
            "compose",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "job",
            "tests/charge/load_e2e.py",
            str(rate),
            os.getenv("LOAD_SECONDS", "60"),
        ]
    )
    stats = []
    while p.poll() is None:
        stats.append(sample())
        time.sleep(3)
    print("RESOURCES", rate, len(stats), [max(v) for v in zip(*stats)], flush=True)
    if p.returncode:
        sys.exit(p.returncode)
    sp.run([sys.executable, "tests/interfaces/interfaces.py", "superset", "grafana"], check=True)
