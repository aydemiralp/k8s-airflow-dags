from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG

with DAG(
    dag_id="spark_ornek",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
) as dag:
    SparkKubernetesOperator(
        task_id="spark_ornek",
        namespace="spark-jobs",
        application_file="spark-ornek.yaml",
        delete_on_termination=False,
    )
