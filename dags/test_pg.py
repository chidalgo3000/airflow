from __future__ import annotations

from datetime import datetime
import os

from airflow import DAG
from airflow.operators.python import PythonOperator

# Postgres provider (ya lo estás usando con psycopg2)
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Para leer Airflow Connection si existe
from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowNotFoundException


def _get_pg_real_hook() -> PostgresHook:
    """
    Preferencia:
      1) Airflow Connection ID = pg_real (recomendado)
      2) Variables de entorno PG_REAL_* (fallback)
    """
    conn_id = "pg_real"

    # 1) Si existe la connection en Airflow, úsala
    try:
        BaseHook.get_connection(conn_id)
        return PostgresHook(postgres_conn_id=conn_id)
    except AirflowNotFoundException:
        pass

    # 2) Fallback: construir URI desde env vars
    host = os.getenv("PG_REAL_HOST", "172.29.93.124")
    port = os.getenv("PG_REAL_PORT", "5432")
    db = os.getenv("PG_REAL_DB", "postgres")
    user = os.getenv("PG_REAL_USER", "")
    pwd = os.getenv("PG_REAL_PASS", "")

    if not user or not pwd:
        raise RuntimeError(
            "No existe la Airflow Connection 'pg_real' y faltan env vars "
            "PG_REAL_USER / PG_REAL_PASS. Crea la connection o define las env vars."
        )

    uri = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
    return PostgresHook(postgres_conn_id=None, uri=uri)


def test_pg_real():
    hook = _get_pg_real_hook()

    # 1) SELECT 1
    one = hook.get_first("SELECT 1;")
    print("✅ SELECT 1 =>", one)

    # 2) Ver si existe la tabla stock_aplicaciones en public
    exists = hook.get_first(
        """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema='public'
              AND table_name='stock_aplicaciones'
        );
        """
    )
    table_exists = bool(exists and exists[0])
    print("📌 ¿Existe public.stock_aplicaciones?:", table_exists)

    if table_exists:
        # 3) Leer algunas filas
        rows = hook.get_records(
            """
            SELECT *
            FROM public.stock_aplicaciones
            LIMIT 20;
            """
        )
        print(f"✅ Leídas {len(rows)} filas desde public.stock_aplicaciones")
        for r in rows[:5]:
            print("ROW:", r)
    else:
        # 4) Listar tablas de public para ayudar a ubicar el nombre correcto
        tables = hook.get_records(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema='public'
            ORDER BY table_name
            LIMIT 200;
            """
        )
        print(f"ℹ️ Tablas en schema public (hasta 200): {len(tables)}")
        for t in tables:
            print(f"- {t[0]}.{t[1]}")


with DAG(
    dag_id="test_pg_real",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # manual
    catchup=False,
    tags=["postgres", "drp", "lab"],
) as dag:
    PythonOperator(
        task_id="test_connection_and_read",
        python_callable=test_pg_real,
    )