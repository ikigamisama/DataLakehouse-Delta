from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, round as _round


def main():
    spark = SparkSession.builder \
        .appName("Gold-Payment-Analytics") \
        .getOrCreate()

    print("Creating Payment Analytics")

    try:
        # Read from Silver
        orders_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/silver/orders_clean")

        # Create payment method analytics
        payment_analytics = orders_df \
            .filter(col("status_category") == "COMPLETED") \
            .groupBy("payment_method") \
            .agg(
                count("order_id").alias("transaction_count"),
                _round(_sum("total_amount"), 2).alias("total_revenue"),
                _round(_sum("total_amount") / count("order_id"),
                       2).alias("avg_transaction_value")
            ) \
            .orderBy(col("total_revenue").desc())

        record_count = payment_analytics.count()
        print(f"Generated {record_count} payment analytics records")

        # Write to Gold layer
        payment_analytics.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save("s3a://datalakehouse/ecommerce/gold/payment_analytics")

        print("✓ Payment analytics created successfully")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
