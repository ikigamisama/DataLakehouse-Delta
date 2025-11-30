"""
Spark Job: Gold Layer Daily Sales Summary
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, avg, date_trunc, round as _round


def main():
    spark = SparkSession.builder \
        .appName("Gold-Daily-Sales") \
        .getOrCreate()

    print("Creating Daily Sales Summary")

    try:
        # Read from Silver
        orders_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/silver/orders_clean")

        # Create daily sales summary
        daily_sales = orders_df \
            .withColumn("sale_date", date_trunc("day", col("order_date"))) \
            .groupBy("sale_date", "status_category") \
            .agg(
                count("order_id").alias("total_orders"),
                _sum("total_amount").alias("total_revenue"),
                _round(avg("total_amount"), 2).alias("avg_order_value"),
                count("customer_id").alias("unique_customers")
            ) \
            .orderBy("sale_date", "status_category")

        record_count = daily_sales.count()
        print(f"Generated {record_count} daily sales records")

        # Write to Gold layer
        daily_sales.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/gold/daily_sales_summary")

        print("✓ Daily sales summary created successfully")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
