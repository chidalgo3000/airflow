from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

def read_real_db():
    hook = PostgresHook(postgres_conn_id="pg_real")

    sql = """
    SELECT *
    FROM public.stock_aplicaciones
    LIMIT 20;
    """

    rows = hook.get_records(sql)
    print(f"Leídas: {len(rows)} filas")
    for r in rows[:5]:
        print(r)

with DAG(
    dag_id="drp_read_pg_real",
    start_date=datetime(2025, 1, 1),
    schedule=None,   # manual
    catchup=False,
    tags=["drp", "postgres"],
) as dag:
    PythonOperator(
        task_id="read_stock_aplicaciones",
        python_callable=read_real_db,
    )
