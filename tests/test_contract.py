import csv
import json
from pathlib import Path

import pytest

from ingestion.data import FIELDS, prepare

ROOT = Path(__file__).resolve().parents[1]


def test_repeatable(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    info = prepare("test")
    assert info == prepare("test") == json.loads((ROOT / "docs/04_preuves/test.json").read_text())
    rows = list(csv.DictReader(open("data/ready/test.csv")))
    assert len({r["transaction_id"] for r in rows}) == 1200
    assert list(rows[0]) == ["transaction_id"] + FIELDS
    assert [int(r["step"]) for r in rows] == sorted(int(r["step"]) for r in rows)


def test_invalid(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("bad.csv").write_text("type,step")
    with pytest.raises(ValueError, match="schéma"):
        prepare("paysim", "bad.csv")


def test_features():
    sql = (ROOT / "spark/sql/features.sql").read_text().lower()
    assert all(
        x not in sql for x in ["fraud", "newbalance", "lead(", "following", "select *"]
    )


def test_route():
    import re

    cfg = json.loads((ROOT / "debezium/config.json").read_text())
    assert (
        re.sub(
            cfg["transforms.route.regex"],
            cfg["transforms.route.replacement"],
            cfg["topic.prefix"] + ".public.events",
        )
        == "transactions.raw"
    )
    assert "database.password" not in cfg


def test_vector_allowlist():
    import ast

    tree = ast.parse((ROOT / "ml/model.py").read_text(encoding="utf8"))
    (inputs,) = [
        ast.literal_eval(n.value)
        for n in tree.body
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "INPUTS"
    ]
    assert inputs == [
        "amount",
        "available",
        "destination_balance",
        "balance_ratio",
        "hour_of_day",
        "encoded",
    ]


def test_monitoring_contract():
    import re

    panels = json.loads((ROOT / "grafana/dashboard.json").read_text(encoding="utf8"))[
        "panels"
    ]
    assert len({p["id"] for p in panels}) == len(panels) == 14
    metrics = set()
    for panel in panels:
        (query,) = panel["targets"]
        assert query["datasource"]["uid"] == "bg"
        assert "$__timeFilter(ts)" in query["rawSql"]
        metrics.add(re.search("metric='([a-z_]+)'", query["rawSql"])[1])
    assert len(metrics) == 14


def test_repository_boundary():
    import subprocess

    tracked = (
        subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT)
        .decode()
        .split(chr(0))
    )
    for name in tracked:
        if name == "artifacts/.gitkeep":
            continue
        assert not name.startswith(
            ("data/ready/", "data/raw/", ".local/", "artifacts/")
        )
        assert not name.endswith((".env", ".key", ".pem", ".log", ".p12"))
    for line in (ROOT / ".env.example").read_text().splitlines():
        if "PASSWORD=" in line:
            assert line.endswith("=")
