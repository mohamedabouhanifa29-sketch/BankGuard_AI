import ast
import hashlib
from pathlib import Path
import runpy
import sys
import types

import pytest

from ingestion.bronze import BLOCK, blocks


ROOT = Path(__file__).resolve().parents[1]


def test_original_byte_for_byte(tmp_path):
    payload = bytes(range(256)) * (BLOCK // 256 + 3)
    csv = tmp_path / "sample.csv"
    csv.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    rows = list(blocks(csv, digest))
    assert [i for _, i, _ in rows] == [0, 1]
    assert all(key == digest for key, _, _ in rows)
    assert b"".join(r[-1] for r in rows) == payload


def test_manifest_mismatch(tmp_path):
    csv = tmp_path / "bad.csv"
    csv.write_bytes(b"changed")
    with pytest.raises(ValueError):
        list(blocks(csv, "0" * 64))


def test_dag_dependencies(monkeypatch):
    paths = {}

    class DAG:
        def __init__(self, name, **kw):
            self.name = name

        def __enter__(self):
            global current
            current = paths[self.name] = []

        def __exit__(self, *args):
            pass

    class Task:
        def __init__(self, op_kwargs, **kw):
            self.job = op_kwargs["job"]
            current.append(self.job)

        def __rshift__(self, other):
            assert current[-2:] == [self.job, other.job]

    for mod, name, obj in [
        ("airflow", "DAG", DAG),
        ("airflow.operators.python", "PythonOperator", Task),
    ]:
        stub = types.ModuleType(mod)
        setattr(stub, name, obj)
        monkeypatch.setitem(sys.modules, mod, stub)
    runpy.run_path(str(ROOT / "airflow/dags/bankguard.py"))
    assert paths["bankguard"] == ["import", "batch", "train", "serve", "check", "replay", "verify", "dashboard"]
    assert paths["bankguard_qualification"] == ["check", "access", "replay", "verify", "dashboard"]
    worker = (ROOT / "scripts/worker.py").read_text(encoding="utf8")
    allowed = {n.value for n in ast.walk(ast.parse(worker)) if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    assert set().union(*paths.values()) <= allowed
