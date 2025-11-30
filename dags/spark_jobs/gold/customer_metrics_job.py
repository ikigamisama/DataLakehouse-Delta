"""
Spark Job: Gold Layer Customer Metrics
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, max as _max, min as _min, datediff, current_date, round as _round


def main():
    spark = SparkSession.builder \
        .appName("Gold-Customer-Metrics") \
        .getOrCreate()

    print("Creating Customer Metrics")

    try:
        # Read from Silver
        orders_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/silver/orders_clean")
        customers_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/silver/customers_clean")

        # Calculate customer metrics
        customer_metrics = orders_df \
            .filter(col("status_category") == "COMPLETED") \
            .groupBy("customer_id") \
            .agg(
                _sum("total_amount").alias("lifetime_value"),
                count("order_id").alias("total_orders"),
                _round(_sum("total_amount") / count("order_id"),
                       2).alias("avg_order_value"),
                _max("order_date").alias("last_order_date"),
                _min("order_date").alias("first_order_date")
            ) \
            .withColumn("days_since_last_order",
                        datediff(current_date(), col("last_order_date"))) \
            .withColumn("customer_tenure_days",
                        datediff(current_date(), col("first_order_date")))

        # Join with customer details
        customer_analytics = customer_metrics.join(
            customers_df.select("customer_id", "email", "first_name",
                                "last_name", "country", "registration_date"),
            on="customer_id",
            how="left"
        )

        record_count = customer_analytics.count()
        print(f"Generated metrics for {record_count} customers")

        # Write to Gold layer
        customer_analytics.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/gold/customer_metrics")

        print("✓ Customer metrics created successfully")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
