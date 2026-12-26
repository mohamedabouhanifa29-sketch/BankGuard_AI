"""Tests HTTP locaux. --control émet des données et demande un arrêt anticipé."""

from pathlib import Path
import csv
import io
import sys
import time
import requests

url = "http://127.0.0.1:3001"
base = url + "/api/"
env = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)
s = requests.Session()
s.headers.update({"Origin": url, "X-BankGuard": "1"})
assert requests.get(base + "rows").status_code == 401
assert s.post(base + "start", json={}).status_code == 401
assert s.post(base + "login", json={"password": env["ADMIN_PASSWORD"]}).ok
assert (
    s.post(
        base + "start", headers={"Origin": "http://localhost:9999"}, json={}
    ).status_code
    == 403
)
for payload in [
    dict(count=0, rate=1),
    dict(count=3, rate=501),
    dict(count=5, rate=1, kind="invalide"),
]:
    assert s.post(base + "start", json=payload).status_code == 422


def get(path, **args):
    r = s.get(base + path, params=args, timeout=130)
    assert r.ok, (path, r.status_code)
    return r.json()


assert s.get(base + "rows?sort=invalid").status_code == 422
assert s.get(base + "overview?start=2020-01-02&end=2020-01-01").status_code == 422
for source in ["live", "test", "paysim"]:
    a = get("overview", source=source)
    print(source, a["total"], flush=True)
    assert (
        sum(r["n"] for r in a["hour"])
        == sum(r["n"] for r in a["type"])
        == a["total"][0]["n"]
    )
    if source == "paysim":
        assert a["total"][0]["n"] == 6362620 and a["total"][0]["labels"] == 8213
    assert len(get("rows", source=source, sort="transaction_id")["rows"]) == 12
for kind in ["TRANSFER", "PAYMENT", "DEBIT", "CASH_IN", "CASH_OUT"]:
    assert all(r["type"] == kind for r in get("rows", kind=kind)["rows"])
for risk in ["LOW", "MEDIUM", "HIGH", "CRITICAL"]:
    assert all(r["risk_level"] == risk for r in get("rows", risk=risk)["rows"])
for sort in [
    "amount",
    "fraud_probability",
    "transaction_id",
    "business_time",
    "prediction_timestamp",
]:
    for asc in [True, False]:
        v = [x[sort] for x in get("rows", sort=sort, asc=asc)["rows"]]
        assert v == sorted(v, reverse=not asc)
r = get("rows", alerts=True)["rows"][0]
assert get("rows", search=r["transaction_id"])["rows"][0] == r
assert s.post(
    base + "review", json=dict(id=r["transaction_id"], decision="En analyse")
).ok
try:
    assert get("rows", search=r["transaction_id"])["rows"][0]["review"] == "En analyse"
finally:
    assert s.post(
        base + "review", json=dict(id=r["transaction_id"], decision=r["review"])
    ).ok
data = s.get(base + "rows?source=test&export=true")
assert (
    len(list(csv.reader(io.StringIO(data.content.decode("utf-8-sig")), delimiter=";")))
    == 501
)
assert all(x["version"] == "1" for x in get("info")["models"].values())
print("Filtres, tri, export, droits, modèles et revue OK", flush=True)
if "--control" in sys.argv:
    r = s.post(
        base + "start", json=dict(count=25, rate=1, kind="PAYMENT", scenario="normale")
    )
    assert r.ok
    assert s.post(base + "start", json=dict(count=3, rate=1)).status_code == 409
    time.sleep(4)
    assert s.post(base + "stop", json={}).ok
    import json

    with s.get(base + "events", stream=True, timeout=40) as response:
        for line in response.iter_lines(chunk_size=1):
            if not line.startswith(b"data: "):
                continue
            job = json.loads(line[6:])["job"]
            if job["state"] != "active":
                break
    print(job["state"], job["inserted"], job.get("scored"), flush=True)
    assert (
        job["state"] == "arrêtée"
        and 0 < job["inserted"] < 25
        and job["inserted"] == job["scored"]
    )
    assert get("overview", run=job["id"])["total"][0]["n"] == job["inserted"]
assert s.post(base + "logout", json={}).ok
assert s.get(base + "rows").status_code == 401
