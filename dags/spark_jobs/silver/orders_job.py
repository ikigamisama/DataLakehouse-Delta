from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, trim, upper, to_timestamp
from delta.tables import DeltaTable


def main():
    spark = SparkSession.builder \
        .appName("Silver-Orders-Transformation") \
        .getOrCreate()

    print("Starting Orders transformation to Silver layer")

    try:
        # Read from Bronze
        bronze_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/bronze/orders")
        print(f"Read {bronze_df.count()} records from Bronze orders")

        # Data Quality Checks and Transformations
        silver_df = bronze_df \
            .filter(col("order_id").isNotNull()) \
            .filter(col("customer_id").isNotNull()) \
            .filter(col("total_amount") > 0) \
            .withColumn("order_date", to_timestamp(col("order_date"))) \
            .withColumn("status", upper(trim(col("status")))) \
            .withColumn("payment_method", upper(trim(col("payment_method")))) \
            .dropDuplicates(["order_id"]) \
            .withColumn(
                "status_category",
                when(col("status").isin("PENDING", "CONFIRMED"), "PROCESSING")
                .when(col("status").isin("SHIPPED", "DELIVERED"), "COMPLETED")
                .otherwise("OTHER")
            )

        print(f"Transformed {silver_df.count()} records")

        # Upsert to Silver layer
        silver_path = "s3a://datalakehouse/ecommerce/silver/orders_clean"

        try:
            silver_table = DeltaTable.forPath(spark, silver_path)

            silver_table.alias("target").merge(
                silver_df.alias("source"),
                "target.order_id = source.order_id"
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()

            print("✓ Performed MERGE operation on existing Silver orders table")
        except:
            silver_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(silver_path)

            print("✓ Created new Silver orders table")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
