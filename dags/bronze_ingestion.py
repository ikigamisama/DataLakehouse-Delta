from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from functions import generate_sample_data

from datetime import datetime
import os


default_args = {
    'owner': 'ikigami',
}

with DAG(
    '2-bronze_ingestion',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    description='Ingest raw e-commerce data to Bronze layer',
    schedule=None,
    catchup=False,
    tags=['bronze', 'ingestion', 'delta-lake'],
) as dag:
    generate_data = PythonOperator(
        task_id='generate_sample_data',
        python_callable=generate_sample_data,
    )

    ingest_bronze = SparkSubmitOperator(
        task_id='ingest_to_bronze',
        application='/opt/airflow/dags/spark_jobs/bronze/ingestion_job.py',
        conn_id='spark_default',
        conf={
            'spark.master': 'spark://spark-master:7077',
            'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
            'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',
            'spark.hadoop.fs.s3a.endpoint': os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000"),
            'spark.hadoop.fs.s3a.access.key': os.getenv("MINIO_ACCESS_KEY", "minioLocalAccessKey"),
            'spark.hadoop.fs.s3a.secret.key': os.getenv("MINIO_SECRET_KEY", "minioLocalSecretKey123"),
            'spark.hadoop.fs.s3a.path.style.access': 'true',
            'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
            'spark.hadoop.fs.s3a.connection.ssl.enabled': 'false',
        },
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    generate_data >> ingest_bronze
