from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from datetime import datetime
from config import DELTA_PACKAGES, SPARK_DELTA_CONF


default_args = {
    'owner': 'ikigami',
}


with DAG(
    '3-gold_aggregation',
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
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    # Task 2: Customer Metrics
    customer_metrics = SparkSubmitOperator(
        task_id='create_customer_metrics',
        application='/opt/airflow/dags/spark_jobs/gold/customer_metrics_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    # Task 3: Product Performance
    product_performance = SparkSubmitOperator(
        task_id='create_product_performance',
        application='/opt/airflow/dags/spark_jobs/gold/product_performance_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    # Task 4: Payment Analytics
    payment_analytics = SparkSubmitOperator(
        task_id='create_sales_by_payment_method',
        application='/opt/airflow/dags/spark_jobs/gold/payment_analytics_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    daily_sales >> customer_metrics >> product_performance >> payment_analytics
