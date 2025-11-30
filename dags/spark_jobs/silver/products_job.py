"""
Spark Job: Silver Layer Products Transformation
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, when
from delta.tables import DeltaTable


def main():
    spark = SparkSession.builder \
        .appName("Silver-Products-Transformation") \
        .getOrCreate()

    print("Starting Products transformation to Silver layer")

    try:
        # Read from Bronze
        bronze_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/bronze/products")
        print(f"Read {bronze_df.count()} records from Bronze products")

        # Data Quality Checks and Transformations
        silver_df = bronze_df \
            .filter(col("product_id").isNotNull()) \
            .filter(col("price") > 0) \
            .withColumn("product_name", trim(col("product_name"))) \
            .withColumn("category", upper(trim(col("category")))) \
            .withColumn(
                "stock_status",
                when(col("stock_quantity") == 0, "OUT_OF_STOCK")
                .when(col("stock_quantity") < 10, "LOW_STOCK")
                .otherwise("IN_STOCK")
            ) \
            .dropDuplicates(["product_id"])

        print(f"Transformed {silver_df.count()} records")

        # Upsert to Silver layer
        silver_path = "s3a://datalakehouse/ecommerce/silver/products_clean"

        try:
            silver_table = DeltaTable.forPath(spark, silver_path)

            silver_table.alias("target").merge(
                silver_df.alias("source"),
                "target.product_id = source.product_id"
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()

            print("✓ Performed MERGE operation on existing Silver products table")
        except:
            silver_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(silver_path)

            print("✓ Created new Silver products table")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
