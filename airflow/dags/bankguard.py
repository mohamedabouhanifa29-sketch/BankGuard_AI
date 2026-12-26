from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def execute_job(job):
    import os

    import requests

    result = requests.post(
        "http://worker:8081/" + job,
        headers={"Authorization": os.environ["WORKER_TOKEN"]},
        timeout=10800,
    )
    result.raise_for_status()


def make(name, schedule, jobs):
    with DAG(
        name,
        schedule=schedule,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        default_args={
            "retries": 2,
            "retry_delay": timedelta(minutes=3),
            "execution_timeout": timedelta(hours=4),
        },
    ) as dag:
        previous = None
        for job, title in jobs.items():
            task = PythonOperator(
                retries=0 if job in {"train", "promote", "replay"} else 2,
                task_id=title, python_callable=execute_job, op_kwargs={"job": job}
            )
            if previous:
                previous >> task
            previous = task
    return dag


# Parcours manuel sur le profil test déjà initialisé. Le service stream
# reste propriétaire du checkpoint. Aucun second consommateur Spark.
qualification = make(
    "bankguard_qualification",
    None,
    {
        "check": "controle_cdc",
        "access": "controle_des_six_roles",
        "replay": "rejeu_cdc_spark_huit_cles",
        "verify": "reconciliation_silver_gold",
        "dashboard": "rapprochement_sql_superset_grafana",
    },
)

main = make(
    "bankguard",
    None,
    {
        "import": "import_integrity",
        "batch": "bronze_gx_silver_gold_features",
        "train": "fit_evaluate_register_candidate",
        "serve": "refresh_active_model",
        "check": "check_cdc",
        "replay": "replay_existing_keys_with_stream",
        "verify": "reconcile_silver_gold",
        "dashboard": "validate_serving_and_dashboards",
    },
)
maintenance = make("bankguard_health", "*/15 * * * *", {"check": "check_connector"})
promotion = make(
    "bankguard_release", None, {"promote": "approve_candidate", "serve": "refresh"}
)
