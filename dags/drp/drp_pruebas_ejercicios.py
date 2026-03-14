from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

from my_lib import start_tomcat, stop_tomcat, change_dns,  start_drp, database_change, stop_drp

with DAG(
	dag_id="drp_pruebas_ejercicios",
	start_date=datetime(2025, 1, 1),
	catchup=False,
	tags=["drp", "enterprise", "pruebas_ejercicios"],
) as dag:

	# obtener parámetros desde Airflow Variables (puedes ajustar los nombres y valores por defecto)
	server = Variable.get("tomcat_nombre_servidor", default_var="172.29.93.124")
	port = int(Variable.get("tomcat_puerto", default_var="8000"))

	t1 = PythonOperator(task_id="start_drp", python_callable=start_drp)
	t2 = PythonOperator(task_id="stop_tomcat", python_callable=stop_tomcat)
	t3 = PythonOperator(task_id="database_change", python_callable=database_change)
	t4 = PythonOperator(task_id="change_dns", python_callable=change_dns)   

	t5 = PythonOperator(
		task_id="start_tomcat",
		python_callable=start_tomcat,
		op_kwargs={"nombre_servidor": server, "puerto": port},
	)
	t6 = PythonOperator(task_id="stop_drp", python_callable=stop_drp)
 
	t1 >> t2 >> t3 >> t4 >> t5 >> t6
