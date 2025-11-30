from pyspark.sql import SparkSession
from datetime import datetime, timezone
import sys

timestamp_now = datetime.now(timezone.utc)
date_str = timestamp_now.strftime('%Y%m%d')


def main():

    spark = SparkSession.builder \
        .appName("Bronze-Ingestion-Job") \
        .getOrCreate()

    print("Spark session created successfully")
    print(f"Spark version: {spark.version}")
    print(f"Spark master: {spark.sparkContext.master}")

    # Get execution date from environment or use current date
    data_dir = '/opt/airflow/data/raw'

    try:
        # Ingest Orders
        print(f"Reading orders from {data_dir}/orders_{date_str}.json")
        orders_df = spark.read.option("multiLine", "true").json(
            f'{data_dir}/orders_{date_str}.json')
        print(f"Orders count: {orders_df.count()}")

        orders_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/bronze/orders")
        print("✓ Orders ingested successfully")

        # Ingest Customers
        print(f"Reading customers from {data_dir}/customers_{date_str}.json")
        customers_df = spark.read.option("multiLine", "true").json(
            f'{data_dir}/customers_{date_str}.json')
        print(f"Customers count: {customers_df.count()}")

        customers_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/bronze/customers")
        print("✓ Customers ingested successfully")

        # Ingest Products
        print(f"Reading products from {data_dir}/products_{date_str}.json")
        products_df = spark.read.option("multiLine", "true").json(
            f'{data_dir}/products_{date_str}.json')
        print(f"Products count: {products_df.count()}")

        products_df.write \
            .format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/bronze/products")
        print("✓ Products ingested successfully")

        print(
            f"✓ All data successfully ingested to Bronze layer for {date_str}")

    except Exception as e:
        print(f"✗ Error during ingestion: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
