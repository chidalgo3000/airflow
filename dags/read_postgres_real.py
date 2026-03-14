from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

def read_table():
    hook = PostgresHook(postgres_conn_id="pg_real")

    # Ajusta el schema/tabla a tu realidad:
    sql = """
    SELECT *
    FROM public.stock_aplicaciones
    LIMIT 20;
    """

    rows = hook.get_records(sql)
    print(f"Filas leídas: {len(rows)}")
    for r in rows[:5]:
        print(r)

with DAG(
    dag_id="read_postgres_real_stock_aplicaciones",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,   # manual
    catchup=False,
    tags=["drp", "postgres"],
) as dag:

    t1 = PythonOperator(
        task_id="read_stock_aplicaciones",
        python_callable=read_table,
    )

    t1
