from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'stock_market_etl',
    default_args=default_args,
    description='ETL pipeline: MySQL -> PySpark transformations -> PostgreSQL',
    schedule_interval='0 3 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['spark', 'etl', 'stocks'],
) as dag:

    run_spark_etl = BashOperator(
        task_id='run_spark_etl',
        bash_command=(
            'docker exec spark-master /opt/spark/bin/spark-submit '
            '--master spark://spark-master:7077 '
            '--packages mysql:mysql-connector-java:8.0.33,org.postgresql:postgresql:42.6.0 '
            '/opt/spark-scripts/data_processing.py'
        )
    )


    run_spark_etl
