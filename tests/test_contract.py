import csv
import json
from pathlib import Path

import pytest

from ingestion.data import FIELDS, prepare

ROOT = Path(__file__).resolve().parents[1]


def test_repeatable(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    info = prepare("test")
    assert info == prepare("test") == json.loads((ROOT / "docs/test.json").read_text())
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
            cfg["topic.prefix"]+".public.events",
        )
        == "transactions.raw"
    )
    assert "database.password" not in cfg
