from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from datetime import datetime
import os


default_args = {
    'owner': 'ikigami',
}

spark_conf = {
    'spark.master': 'spark://spark-master:7077',
    'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
    'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',
    'spark.hadoop.fs.s3a.endpoint': os.getenv("MINIO_ENDPOINT_URL", "http://minio:9000"),
    'spark.hadoop.fs.s3a.access.key': os.getenv("MINIO_ACCESS_KEY", "minioLocalAccessKey"),
    'spark.hadoop.fs.s3a.secret.key': os.getenv("MINIO_SECRET_KEY", "minioLocalSecretKey123"),
    'spark.hadoop.fs.s3a.path.style.access': 'true',
    'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
    'spark.hadoop.fs.s3a.connection.ssl.enabled': 'false',
}

with DAG(
    '3-silver_transformation',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    description='Transform and clean data from Bronze to Silver layer',
    schedule=None,
    catchup=False,
    tags=['silver', 'transformation', 'data-quality'],
) as dag:
    transform_orders = SparkSubmitOperator(
        task_id='transform_orders_to_silver',
        application='/opt/airflow/dags/spark_jobs/silver/orders_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    transform_customers = SparkSubmitOperator(
        task_id='transform_customers_to_silver',
        application='/opt/airflow/dags/spark_jobs/silver/customers_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    transform_products = SparkSubmitOperator(
        task_id='transform_products_to_silver',
        application='/opt/airflow/dags/spark_jobs/silver/products_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    transform_orders >> transform_customers >> transform_products
