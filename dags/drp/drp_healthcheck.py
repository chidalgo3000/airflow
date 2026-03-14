from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


def _audit(component: str, check_name: str, status: str, details: str = "", extra: dict | None = None):
    hook = PostgresHook(postgres_conn_id="pg_real")
    hook.run(
        """
        INSERT INTO drp.audit(component, check_name, status, details, extra)
        VALUES (%s, %s, %s, %s, %s::jsonb)
        """,
        parameters=(component, check_name, status, details, (extra or {}).__repr__().replace("'", '"')),
    )


def check_db():
    hook = PostgresHook(postgres_conn_id="pg_real")
    t0 = datetime.utcnow()
    one = hook.get_first("SELECT 1;")
    ms = int((datetime.utcnow() - t0).total_seconds() * 1000)

    if one and one[0] == 1:
        _audit("postgres", "select_1", "OK", f"Latency={ms}ms", {"latency_ms": ms})
    else:
        _audit("postgres", "select_1", "FAIL", "Unexpected result", {"result": one})
        raise RuntimeError(f"Unexpected result: {one}")


def check_audit_table():
    hook = PostgresHook(postgres_conn_id="pg_real")
    exists = hook.get_first(
        """
        SELECT EXISTS (
          SELECT 1 FROM information_schema.tables
          WHERE table_schema='drp' AND table_name='audit'
        );
        """
    )
    if exists and exists[0] is True:
        _audit("postgres", "audit_table_exists", "OK", "drp.audit exists")
    else:
        _audit("postgres", "audit_table_exists", "FAIL", "Missing drp.audit")
        raise RuntimeError("Missing drp.audit table")


with DAG(
    dag_id="drp_healthcheck_enterprise",
    start_date=datetime(2025, 1, 1),
    schedule="*/15 * * * *",  # cada 15 min
    catchup=False,
    tags=["drp", "enterprise", "health"],
) as dag:
    PythonOperator(task_id="check_db", python_callable=check_db)
    PythonOperator(task_id="check_audit_table", python_callable=check_audit_table)