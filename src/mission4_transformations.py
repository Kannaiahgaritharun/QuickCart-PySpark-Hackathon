
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, count,
    countDistinct, avg, datediff,
    date_format, when, round
)

# --------------------------------------------------
# 1. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("QuickCart_Mission4_Transformations")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========== MISSION 4: ADVANCED TRANSFORMATIONS ==========\n")

# --------------------------------------------------
# 2. READ INTEGRATED DATASET
# --------------------------------------------------

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("output/integrated/orders_with_all_sources")
)

print("Integrated source records:", df.count())

# --------------------------------------------------
# 3. CALCULATE GROSS AMOUNT, DISCOUNT AND NET SALES
# --------------------------------------------------

df = (
    df
    .withColumn(
        "gross_amount",
        round(col("quantity") * col("unit_price"), 2)
    )
    .withColumn(
        "discount_amount",
        round(col("discount"), 2)
    )
    .withColumn(
        "net_sales",
        round(col("gross_amount") - col("discount_amount"), 2)
    )
)

print("\nSALES CALCULATION PREVIEW")
df.select(
    "order_id",
    "quantity",
    "unit_price",
    "gross_amount",
    "discount_amount",
    "net_sales"
).show(10, truncate=False)

# --------------------------------------------------
# 4. DAILY REVENUE
# --------------------------------------------------

daily_revenue = (
    df.groupBy("order_date")
    .agg(
        round(spark_sum("net_sales"), 2).alias("daily_revenue"),
        count("order_id").alias("total_orders")
    )
    .orderBy("order_date")
)

daily_revenue.show(20, truncate=False)

# --------------------------------------------------
# 5. MONTHLY REVENUE
# --------------------------------------------------

monthly_revenue = (
    df.withColumn(
        "order_month",
        date_format(col("order_date"), "yyyy-MM")
    )
    .groupBy("order_month")
    .agg(
        round(spark_sum("net_sales"), 2).alias("monthly_revenue"),
        count("order_id").alias("total_orders")
    )
    .orderBy("order_month")
)

print("\nMONTHLY REVENUE")
monthly_revenue.show(50, truncate=False)

# --------------------------------------------------
# 6. CATEGORY-WISE PERFORMANCE
# --------------------------------------------------

category_performance = (
    df.groupBy("category")
    .agg(
        round(spark_sum("net_sales"), 2).alias("total_revenue"),
        spark_sum("quantity").alias("total_quantity"),
        count("order_id").alias("total_orders")
    )
    .orderBy(col("total_revenue").desc())
)

print("\nCATEGORY PERFORMANCE")
category_performance.show(50, truncate=False)

# --------------------------------------------------
# 7. SALES CHANNEL PERFORMANCE
# --------------------------------------------------

channel_performance = (
    df.groupBy("channel")
    .agg(
        round(spark_sum("net_sales"), 2).alias("total_sales"),
        count("order_id").alias("total_orders")
    )
    .orderBy(col("total_sales").desc())
)

print("\nCHANNEL PERFORMANCE")
channel_performance.show(50, truncate=False)

# --------------------------------------------------
# 8. CUSTOMER LIFETIME SPENDING
# --------------------------------------------------

customer_spending = (
    df.groupBy("customer_id", "customer_name", "customer_city")
    .agg(
        round(spark_sum("net_sales"), 2).alias("lifetime_spend"),
        countDistinct("order_id").alias("total_orders")
    )
    .withColumn(
        "customer_type",
        when(col("total_orders") > 1, "Repeat Customer")
        .otherwise("One-Time Customer")
    )
    .orderBy(col("lifetime_spend").desc())
)

print("\nTOP 20 CUSTOMERS BY LIFETIME SPENDING")
customer_spending.show(20, truncate=False)

print("\nCUSTOMER TYPE SUMMARY")
customer_spending.groupBy("customer_type").agg(
    count("*").alias("customer_count")
).show()

# --------------------------------------------------
# 9. DELIVERY DURATION
# --------------------------------------------------

delivery_metrics = (
    df.withColumn(
        "delivery_duration_days",
        datediff(col("latest_delivery_date"), col("first_dispatch_date"))
    )
)

print("\nDELIVERY DURATION PREVIEW")
delivery_metrics.select(
    "order_id",
    "first_dispatch_date",
    "latest_delivery_date",
    "delivery_duration_days",
    "delivery_statuses"
).show(10, truncate=False)

print("\nAVERAGE DELIVERY DURATION")
delivery_metrics.filter(
    col("delivery_duration_days").isNotNull()
).agg(
    round(avg("delivery_duration_days"), 2).alias(
        "average_delivery_days"
    )
).show()

# --------------------------------------------------
# 10. SAVE TRANSFORMED DATASETS
# --------------------------------------------------

output_path = "output/transformations/"

df.write.mode("overwrite").option(
    "header", True
).csv(output_path + "sales_details")

daily_revenue.write.mode("overwrite").option(
    "header", True
).csv(output_path + "daily_revenue")

monthly_revenue.write.mode("overwrite").option(
    "header", True
).csv(output_path + "monthly_revenue")

category_performance.write.mode("overwrite").option(
    "header", True
).csv(output_path + "category_performance")

channel_performance.write.mode("overwrite").option(
    "header", True
).csv(output_path + "channel_performance")

customer_spending.write.mode("overwrite").option(
    "header", True
).csv(output_path + "customer_spending")

delivery_metrics.write.mode("overwrite").option(
    "header", True
).csv(output_path + "delivery_metrics")

print("\nALL TRANSFORMATION OUTPUTS SAVED SUCCESSFULLY.")
print("Output folder:", output_path)

print("\n========== MISSION 4 FINISHED ==========\n")

spark.stop()
