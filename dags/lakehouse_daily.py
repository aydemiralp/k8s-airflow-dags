from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG


def step(name):
    return SparkKubernetesOperator(
        task_id=name,
        namespace="spark-jobs",
        application_file="lakehouse-job.yaml",   # {{ params.step }} ve {{ ds }} burada doldurulur
        params={"step": name},
        delete_on_termination=False,
    )


with DAG(
    dag_id="lakehouse_daily",
    start_date=datetime(2026, 11, 29),
    schedule="@daily",          # her gün 00:00 UTC
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg"],
) as dag:
    bronze = step("bronze")
    silver = step("silver")
    gold = step("gold")
    report = step("report")

    bronze >> silver >> gold >> report
