"""
Sample Airflow DAG for Wheel Product
This DAG demonstrates a typical ETL workflow using PySpark
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.dummy import DummyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email': ['data-eng@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='sample_wheel_etl_dag',
    default_args=default_args,
    description='Sample ETL DAG for Wheel product',
    schedule_interval='0 6 * * *',  # Daily at 6 AM
    catchup=False,
    tags=['wheel', 'etl', 'sample'],
) as dag:

    # Start task
    start = DummyOperator(
        task_id='start'
    )

    # Extract task - Read data from source
    extract_data = SparkSubmitOperator(
        task_id='extract_data',
        application='/path/to/spark/python/src/sample_job.py',
        name='wheel_extract_data',
        conf={
            'spark.executor.memory': '4g',
            'spark.executor.cores': '2',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--job-type', 'extract',
            '--source-path', 's3://bucket/input/data/',
            '--target-path', 's3://bucket/staging/data/',
        ],
        verbose=True,
    )

    # Transform task - Apply business logic
    transform_data = SparkSubmitOperator(
        task_id='transform_data',
        application='/path/to/spark/python/src/sample_job.py',
        name='wheel_transform_data',
        conf={
            'spark.executor.memory': '4g',
            'spark.executor.cores': '2',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--job-type', 'transform',
            '--source-path', 's3://bucket/staging/data/',
            '--target-path', 's3://bucket/processed/data/',
        ],
        verbose=True,
    )

    # Load task - Write to target
    load_data = SparkSubmitOperator(
        task_id='load_data',
        application='/path/to/spark/python/src/sample_job.py',
        name='wheel_load_data',
        conf={
            'spark.executor.memory': '4g',
            'spark.executor.cores': '2',
            'spark.driver.memory': '2g',
        },
        application_args=[
            '--job-type', 'load',
            '--source-path', 's3://bucket/processed/data/',
            '--target-table', 'wheel_db.target_table',
        ],
        verbose=True,
    )

    # End task
    end = DummyOperator(
        task_id='end'
    )

    # Define task dependencies
    start >> extract_data >> transform_data >> load_data >> end

