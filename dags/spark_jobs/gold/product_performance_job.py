"""
Spark Job: Gold Layer Product Performance
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, round as _round


def main():
    spark = SparkSession.builder \
        .appName("Gold-Product-Performance") \
        .getOrCreate()

    print("Creating Product Performance Analytics")

    try:
        # Read from Silver
        products_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/silver/products_clean")

        # Create product performance metrics
        product_performance = products_df \
            .groupBy("category", "stock_status") \
            .agg(
                count("product_id").alias("product_count"),
                _round(_sum("price"), 2).alias("total_inventory_value"),
                _round(_sum("stock_quantity"), 0).alias("total_stock_units"),
                _round(_sum("price") / count("product_id"),
                       2).alias("avg_product_price")
            ) \
            .orderBy("category", "stock_status")

        record_count = product_performance.count()
        print(f"Generated {record_count} product performance records")

        # Write to Gold layer
        product_performance.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/gold/product_performance")

        print("✓ Product performance analytics created successfully")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
