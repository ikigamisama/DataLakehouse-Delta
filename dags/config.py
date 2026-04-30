# dags/config.py
import os

SPARK_DELTA_CONF = {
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

DELTA_PACKAGES = 'io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4'
