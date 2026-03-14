from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2
import requests
import os

PG_HOST = "postgres"
PG_DB = os.getenv("POSTGRES_DB", "airflow")  # dentro de airflow contenedor no lee .env, pero DB es airflow
PG_USER = "airflow"
PG_PASS = "airflow"

def upsert_drp_sample():
    conn = psycopg2.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PASS)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS drp_incidents (
          id SERIAL PRIMARY KEY,
          app_name TEXT NOT NULL,
          severity TEXT NOT NULL,
          status TEXT NOT NULL,
          created_at TIMESTAMP NOT NULL DEFAULT NOW()
        );
    """)

    cur.execute("""
        INSERT INTO drp_incidents (app_name, severity, status)
        VALUES
          ('wmos-san-bernardo', 'HIGH', 'OPEN'),
          ('nsr-dad', 'MEDIUM', 'MITIGATING'),
          ('saldos-non-store-retail', 'LOW', 'OBSERVATION');
    """)

    conn.commit()
    cur.close()
    conn.close()

def call_drp_api():
    # dentro de docker, el host del servicio es "drp-api"
    url = "http://drp-api:5000/drp/incidents"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    data = r.json()
    print("Incidents from API (top 5):", data[:5])

with DAG(
    dag_id="drp_lab_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id="seed_postgres_with_drp_incidents",
        python_callable=upsert_drp_sample
    )

    t2 = PythonOperator(
        task_id="call_drp_api_and_print",
        python_callable=call_drp_api
    )

    t1 >> t2
