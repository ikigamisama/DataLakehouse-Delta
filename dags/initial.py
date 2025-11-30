from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator

from datetime import datetime


default_args = {
    'owner': 'ikigami',
}

with DAG(
    '1-init_s3_setup',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    description='Initial setup s3 minio for datalakehouse',
    schedule=None,
    catchup=False,
    tags=['s3', 'minio', 'init']
) as dag:
    analytics_bucket = "datalakehouse"

    create_s3_bucket = S3CreateBucketOperator(
        task_id="create_s3_bucket",
        bucket_name=analytics_bucket,
        aws_conn_id="aws_default"
    )

    create_s3_bucket
