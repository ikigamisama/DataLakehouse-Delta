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
    '4-gold_aggregation',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    description='Create business-level aggregations in Gold layer',
    schedule=None,
    catchup=False,
    tags=['gold', 'analytics', 'aggregation'],
) as dag:
    daily_sales = SparkSubmitOperator(
        task_id='create_daily_sales_summary',
        application='/opt/airflow/dags/spark_jobs/gold/daily_sales_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    # Task 2: Customer Metrics
    customer_metrics = SparkSubmitOperator(
        task_id='create_customer_metrics',
        application='/opt/airflow/dags/spark_jobs/gold/customer_metrics_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    # Task 3: Product Performance
    product_performance = SparkSubmitOperator(
        task_id='create_product_performance',
        application='/opt/airflow/dags/spark_jobs/gold/product_performance_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    # Task 4: Payment Analytics
    payment_analytics = SparkSubmitOperator(
        task_id='create_sales_by_payment_method',
        application='/opt/airflow/dags/spark_jobs/gold/payment_analytics_job.py',
        conn_id='spark_default',
        conf=spark_conf,
        packages='io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4',
        verbose=True,
    )

    daily_sales >> customer_metrics >> product_performance >> payment_analytics
