from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, task


def step(name):
    return SparkKubernetesOperator(
        task_id=name,
        namespace="spark-jobs",
        application_file="lakehouse-job.yaml",   # {{ params.step }} ve {{ ds }} burada doldurulur
        params={"step": name},
        delete_on_termination=False,
    )


@task(task_id="clickhouse_load", retries=2, retry_delay=timedelta(minutes=1))
def clickhouse_load(ds=None):
    """Gold'daki geniş tablonun o günkü bölümünü ClickHouse'a aktarır (Trino üzerinden). Tekrar çalışması güvenli."""
    import ch_load          # dags/ klasöründeki ch_load.py (yalnızca standart kütüphane)

    return ch_load.load_day(ds)


with DAG(
    dag_id="lakehouse_daily",
    start_date=datetime(2026, 11, 29),
    schedule="@daily",          # her gün 00:00 UTC
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg", "clickhouse"],
) as dag:
    bronze = step("bronze")
    silver = step("silver")
    gold = step("gold")
    report = step("report")
    to_clickhouse = clickhouse_load()

    bronze >> silver >> gold >> [report, to_clickhouse]