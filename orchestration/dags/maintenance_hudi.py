# -*- coding: utf-8 -*-
"""DAG maintenance_hudi (partie 4) : une fois par semaine, supprime les anciennes versions
des fichiers des tables Hudi de la zone Gold, pour garder un stockage raisonnable."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

JOBS = "/opt/airflow/jobs"
PYTHONPATH = JOBS + "/lakehouse:" + JOBS + "/orchestration"

with DAG(
    dag_id="maintenance_hudi",
    description="Nettoyage hebdomadaire des anciennes versions des tables Hudi Gold",
    start_date=datetime(2026, 12, 1),
    # le dimanche à 3 h, après le DAG quotidien de minuit
    schedule="0 3 * * 0",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "owner": "etudiant4"},
    tags=["il08", "maintenance"],
) as dag:

    nettoyage_hudi = SparkSubmitOperator(
        task_id="nettoyage_hudi",
        conn_id="spark_local",
        application=JOBS + "/orchestration/maintenance_hudi.py",
        name="il08-maintenance-hudi",
        driver_memory="1g",
        env_vars={"PYTHONPATH": PYTHONPATH},
    )
