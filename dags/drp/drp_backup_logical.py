from __future__ import annotations

from datetime import datetime
import json
import gzip
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


BACKUP_DIR = "/opt/airflow/backups"  # lo mapeamos como volumen


def logical_backup_stock_drp():
    hook = PostgresHook(postgres_conn_id="pg_real")

    # Ajusta tabla objetivo
    rows = hook.get_records("SELECT * FROM public.stock_drp LIMIT 50000;")

    payload = {
        "ts": datetime.utcnow().isoformat(),
        "table": "public.stock_drp",
        "rows": rows,
    }

    fname = f"{BACKUP_DIR}/stock_drp_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json.gz"
    os.makedirs(os.path.dirname(fname), exist_ok=True)
    with gzip.open(fname, "wt", encoding="utf-8") as f:
        json.dump(payload, f, default=str)

    hook.run(
        """
        INSERT INTO drp.audit(component, check_name, status, details, extra)
        VALUES ('backup', 'logical_backup_stock_drp', 'OK', %s, %s::jsonb)
        """,
        parameters=(f"Saved {len(rows)} rows to {fname}", '{"type":"logical","table":"public.stock_drp"}'),
    )


with DAG(
    dag_id="drp_backup_logical_enterprise",
    start_date=datetime(2025, 1, 1),
    schedule="0 2 * * *",  # diario 02:00
    catchup=False,
    tags=["drp", "enterprise", "backup"],
) as dag:
    PythonOperator(task_id="logical_backup_stock_drp", python_callable=logical_backup_stock_drp)