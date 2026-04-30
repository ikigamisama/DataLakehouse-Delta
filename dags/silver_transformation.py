from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from datetime import datetime
from config import DELTA_PACKAGES, SPARK_DELTA_CONF


default_args = {
    'owner': 'ikigami',
}


with DAG(
    '2-silver_transformation',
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
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    transform_customers = SparkSubmitOperator(
        task_id='transform_customers_to_silver',
        application='/opt/airflow/dags/spark_jobs/silver/customers_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    transform_products = SparkSubmitOperator(
        task_id='transform_products_to_silver',
        application='/opt/airflow/dags/spark_jobs/silver/products_job.py',
        conn_id='spark_default',
        conf=SPARK_DELTA_CONF,
        packages=DELTA_PACKAGES,
        verbose=True,
    )

    transform_orders >> transform_customers >> transform_products
