from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from functions import generate_sample_data

from datetime import datetime
from config import DELTA_PACKAGES, SPARK_DELTA_CONF


default_args = {
    'owner': 'ikigami',
}

with DAG(
    '1-bronze_ingestion',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    description='Ingest raw e-commerce data to Bronze layer',
    schedule=None,
    catchup=False,
    tags=['bronze', 'ingestion', 'delta-lake'],
) as dag:

    analytics_bucket = "datalakehouse"

    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket",
        bucket_name=analytics_bucket,
        aws_conn_id="aws_default"
    )

    generate_data = PythonOperator(
        task_id='generate_sample_data',
        python_callable=generate_sample_data,
    )

    ingest_bronze = SparkSubmitOperator(
        task_id='ingest_to_bronze',
        application='/opt/airflow/dags/spark_jobs/bronze/ingestion_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    create_s3_bucket >> generate_data >> ingest_bronze
