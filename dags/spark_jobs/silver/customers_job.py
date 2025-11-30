from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, regexp_replace, to_date
from delta.tables import DeltaTable


def main():
    spark = SparkSession.builder \
        .appName("Silver-Customers-Transformation") \
        .getOrCreate()

    print("Starting Customers transformation to Silver layer")

    try:
        # Read from Bronze
        bronze_df = spark.read.format("delta").load(
            "s3a://datalakehouse/ecommerce/bronze/customers")
        print(f"Read {bronze_df.count()} records from Bronze customers")

        # Data Quality Checks and Transformations
        silver_df = bronze_df \
            .filter(col("customer_id").isNotNull()) \
            .filter(col("email").isNotNull()) \
            .withColumn("email", lower(trim(col("email")))) \
            .withColumn("first_name", trim(col("first_name"))) \
            .withColumn("last_name", trim(col("last_name"))) \
            .withColumn("phone", regexp_replace(col("phone"), "[^0-9+]", "")) \
            .withColumn("registration_date", to_date(col("registration_date"))) \
            .dropDuplicates(["customer_id"]) \
            .dropDuplicates(["email"])

        print(f"Transformed {silver_df.count()} records")

        # Upsert to Silver layer
        silver_path = "s3a://datalakehouse/ecommerce/silver/customers_clean"

        try:
            silver_table = DeltaTable.forPath(spark, silver_path)

            silver_table.alias("target").merge(
                silver_df.alias("source"),
                "target.customer_id = source.customer_id"
            ).whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()

            print("✓ Performed MERGE operation on existing Silver customers table")
        except:
            silver_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(silver_path)

            print("✓ Created new Silver customers table")

    except Exception as e:
        print(f"✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
