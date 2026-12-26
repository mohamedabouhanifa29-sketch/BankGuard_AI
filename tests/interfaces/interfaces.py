"""Vérifications locales en lecture seule. Ne journalise aucun secret."""

import sys
from pathlib import Path

import requests

env = dict(x.split("=", 1) for x in Path(".env").read_text().splitlines() if "=" in x)
auth = ("admin", env["ADMIN_PASSWORD"])


def check_grafana():
    def fetch(path):
        r = requests.get("http://127.0.0.1:13000/api/" + path, auth=auth, timeout=10)
        r.raise_for_status()
        return r.json()

    assert fetch("health")["database"] == "ok"
    panels = fetch("dashboards/uid/bankguard")["dashboard"]["panels"]
    rules = fetch("v1/provisioning/alert-rules")
    assert len(panels) == 14 and len(rules) >= 6
    for panel in panels:
        response = requests.post(
            "http://127.0.0.1:13000/api/ds/query",
            auth=auth,
            json={"queries": panel["targets"], "from": "now-24h", "to": "now"},
            timeout=20,
        )
        response.raise_for_status()
        result = response.json()["results"]["A"]
        assert not result.get("error"), panel["title"]
        data = result["frames"][0]["data"]["values"]
        if not data:
            print(panel["id"], panel["title"], "aucun point sur 24 h")
            continue
        timestamps, values = data
        assert timestamps and len(timestamps) == len(values)
        assert all(isinstance(v, (float, int)) for v in values)
        print(panel["id"], panel["title"], len(values), timestamps[-1], values[-1])
    print(
        "Grafana",
        len(panels),
        "panneaux",
        len(rules),
        "règles",
        fetch("datasources/uid/bg/health")["status"],
    )


def check_superset(schema="serving"):
    base = "http://127.0.0.1:18088/api/v1/"
    session = requests.Session()
    token = session.post(
        base + "security/login",
        json=dict(username=auth[0], password=auth[1], provider="db", refresh=True),
        timeout=20,
    ).json()["access_token"]
    session.headers.update({"Authorization": "Bearer " + token})
    for name in ["dashboard", "chart", "dataset"]:
        r = session.get(base + name + "/", timeout=20)
        r.raise_for_status()
        print(name, r.json()["count"])
        required = (
            {"dashboard": 6, "chart": 35, "dataset": 18}
            if schema == "paysim"
            else {"dashboard": 5, "chart": 26, "dataset": 12}
        )
        assert r.json()["count"] >= required[name]
        if name == "dashboard":
            for page in range(1, 7 if schema == "paysim" else 6):
                detail = session.get(base + f"dashboard/bankguard-{page}", timeout=20)
                detail.raise_for_status()
                payload = detail.json()["result"]
                assert payload["published"] and "CHART-" in payload["position_json"]
                if page == 2:
                    assert "NATIVE_FILTER-type" in payload["json_metadata"]
    fact = next(
        x
        for x in r.json()["result"]
        if x["table_name"]
        == ("ps_fact_transactions" if schema == "paysim" else "fact_transactions")
        and x["schema"] == schema
    )
    session.headers.update(
        {
            "X-CSRFToken": session.get(
                base + "security/csrf_token/", timeout=20
            ).json()["result"]
        }
    )
    metrics = [
        dict(expressionType="SQL", sqlExpression=expr, label=label)
        for label, expr in [
            ("volume", "SUM(amount)"),
            ("alerts", "SUM(prediction)"),
            ("labels", "SUM(confirmed)"),
            ("n", "COUNT(*)"),
        ]
    ]
    response = session.post(
        base + "chart/data",
        json=dict(
            datasource=dict(id=fact["id"], type="table"),
            force=True,
            queries=[dict(metrics=metrics, columns=[], row_limit=1)],
            result_format="json",
            result_type="full",
        ),
        timeout=30,
    )
    response.raise_for_status()
    result = response.json()["result"][0]["data"][0]
    print("Superset", result)
    if schema == "paysim":
        assert int(result["alerts"]) == 8054
        assert (
            int(result["n"]),
            int(result["labels"]),
            round(float(result["volume"]), 2),
        ) == (6362620, 8213, 1144392944759.77)
    elif env["SOURCE"] == "test":
        baseline = session.post(
            base + "chart/data",
            json=dict(
                datasource=dict(id=fact["id"], type="table"),
                force=True,
                queries=[
                    dict(
                        metrics=metrics,
                        columns=[],
                        filters=[dict(col="source", op="==", val="test")],
                        row_limit=1,
                    )
                ],
                result_format="json",
                result_type="full",
            ),
            timeout=30,
        )
        baseline.raise_for_status()
        original = baseline.json()["result"][0]["data"][0]
        assert (
            int(original["n"]),
            int(original["labels"]),
            float(original["volume"]),
        ) == (1200, 71, 538903)
        assert int(result["labels"]) == 71 and int(result["n"]) >= 1200
        assert float(result["volume"]) >= 538903


if __name__ == "__main__":
    for tool in sys.argv[1:]:
        {
            "grafana": check_grafana,
            "superset": check_superset,
            "paysim": lambda: check_superset("paysim"),
        }[tool]()
