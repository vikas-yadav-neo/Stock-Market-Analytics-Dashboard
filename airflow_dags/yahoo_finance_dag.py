from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 13),
    'retries': 1,
}

with DAG(
    dag_id='yahoo_finance_spark_job',
    default_args=default_args,
    description='Fetch stock data from yfinance and push to MySQL via Spark',
    schedule_interval='0 6 * * *',
    catchup=False,
) as dag:

    run_spark_job = BashOperator(
        task_id="run_spark_submit",
        bash_command="""
            docker exec spark-master /opt/spark/bin/spark-submit \
            --packages mysql:mysql-connector-java:8.0.33 \
            /opt/spark-scripts/yahoo_finance.py
        """
    )


    run_spark_job
