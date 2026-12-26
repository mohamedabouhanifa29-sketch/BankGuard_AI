"""Vérifier les faits servis et les deux interfaces depuis le worker."""
import os

import requests

from ingestion.cdc import db


def main():
    with db() as conn, conn.cursor() as cur:
        cur.execute("""
            select count(*),count(distinct transaction_id),count(fraud_probability),
                   sum(amount),sum(prediction)
            from serving.fact_transactions
        """)
        n, unique, scored, amount, alerts = cur.fetchone()
        cur.execute("select sum(transactions),sum(volume),sum(alerts) from serving.gold_hourly_statistics")
        if not n or n != unique or n != scored or cur.fetchone() != (n, amount, alerts):
            raise ValueError("Incohérence entre les faits et les indicateurs horaires")
    base = "http://superset:8088/api/v1"
    r = requests.post(base + "/security/login", timeout=15, json={
        "username": "admin", "password": os.environ["ADMIN_PASSWORD"], "provider": "db"
    })
    r.raise_for_status()
    headers = {"Authorization": "Bearer " + r.json()["access_token"]}
    for i in range(1, 7):
        response = requests.get(f"{base}/dashboard/bankguard-{i}", headers=headers, timeout=15)
        response.raise_for_status()
        if not response.json()["result"]["id"]:
            raise ValueError("Dashboard absent")
    if requests.get("http://grafana:3000/api/health", timeout=10).json()["database"] != "ok":
        raise ValueError("Grafana indisponible")
    print(f"Faits {n}, volume {amount}, alertes {alerts}, six dashboards disponibles")


if __name__ == "__main__":
    main()
