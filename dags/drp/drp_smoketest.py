from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

from my_lib import check_critical_table, check_endpoints, change_dns

with DAG(
    dag_id="drp_smoketest_enterprise",
    start_date=datetime(2025, 1, 1),
    schedule="0 */6 * * *",  # cada 6 horas
    catchup=False,
    tags=["drp", "enterprise", "smoketest"],
) as dag:
    t1 = PythonOperator(task_id="check_critical_table", python_callable=check_critical_table)
    t2 = PythonOperator(task_id="change_dns", python_callable=change_dns)
    t3 = PythonOperator(task_id="check_endpoints", python_callable=check_endpoints)
    t1 >> t2 >> t3