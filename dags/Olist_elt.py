from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import logging

default_args = {
    'owner': 'Alaa',
    'start_date': datetime(2025, 12, 6),
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

def run_script(script_path):
    logging.info(f"Starting script: {script_path}")
    try:
        subprocess.run(["python", script_path], check=True)
        logging.info(f"Finished script: {script_path} successfully")
    except subprocess.CalledProcessError as e:
        logging.error(f"Script failed: {script_path}")
        raise e

def run_bronze():
    run_script("/home/alaa/pyspark_project/OList_Project/scripts/bronze_layer.py")

def run_silver():
    run_script("/home/alaa/pyspark_project/OList_Project/scripts/silver_layer.py")

def run_gold():
    run_script("/home/alaa/pyspark_project/OList_Project/scripts/gold_layer.py")

with DAG(
    'olist_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description="Olist ETL/ELT pipeline with Bronze, Silver, Gold layers"
) as dag:

    task_bronze = PythonOperator(
        task_id='bronze_layer',
        python_callable=run_bronze
    )

    task_silver = PythonOperator(
        task_id='silver_layer',
        python_callable=run_silver
    )

    task_gold = PythonOperator(
        task_id='gold_layer',
        python_callable=run_gold
    )

    task_bronze >> task_silver >> task_gold
