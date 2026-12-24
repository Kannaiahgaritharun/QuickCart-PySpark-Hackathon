
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, countDistinct,
    row_number, rank, dense_rank,
    sum as window_sum
)
from pyspark.sql.window import Window

# --------------------------------------------------
# 1. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("QuickCart_Mission5_Window_Functions")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========== MISSION 5: WINDOW FUNCTIONS ==========\n")

# --------------------------------------------------
# 2. READ TRANSFORMED DATA
# --------------------------------------------------

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("output/transformations/sales_details")
)

print("Source records:", df.count())

# --------------------------------------------------
# 3. TOP PRODUCTS WITHIN EACH CATEGORY
# --------------------------------------------------

product_sales = (
    df.filter(col("product_id").isNotNull() & col("category").isNotNull())
    .groupBy("category", "product_id", "product_name")
    .agg(
        window_sum("net_sales").alias("total_revenue")
    )
)

product_window = (
    Window.partitionBy("category")
    .orderBy(col("total_revenue").desc())
)

top_products = (
    product_sales
    .withColumn("product_rank", dense_rank().over(product_window))
    .filter(col("product_rank") <= 3)
    .orderBy("category", "product_rank")
)

print("\nTOP 3 PRODUCTS WITHIN EACH CATEGORY")
top_products.show(100, truncate=False)

# --------------------------------------------------
# 4. RANK CUSTOMERS BY SPENDING WITHIN EACH CITY
# --------------------------------------------------

customer_sales = (
    df.filter(
        col("customer_id").isNotNull() &
        col("customer_city").isNotNull()
    )
    .groupBy("customer_id", "customer_name", "customer_city")
    .agg(
        window_sum("net_sales").alias("total_spending"),
        countDistinct("order_id").alias("total_orders")
    )
)

city_window = (
    Window.partitionBy("customer_city")
    .orderBy(col("total_spending").desc())
)

ranked_customers = (
    customer_sales
    .withColumn("city_rank", dense_rank().over(city_window))
    .filter(col("city_rank") <= 5)
    .orderBy("customer_city", "city_rank")
)

print("\nTOP 5 CUSTOMERS IN EACH CITY")
ranked_customers.show(100, truncate=False)

# --------------------------------------------------
# 5. RUNNING DAILY REVENUE
# --------------------------------------------------

daily_revenue = (
    df.groupBy("order_date")
    .agg(
        window_sum("net_sales").alias("daily_revenue")
    )
)

running_window = (
    Window.orderBy("order_date")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

running_revenue = (
    daily_revenue
    .withColumn(
        "cumulative_revenue",
        window_sum("daily_revenue").over(running_window)
    )
    .orderBy("order_date")
)

print("\nRUNNING DAILY REVENUE")
running_revenue.show(20, truncate=False)

# --------------------------------------------------
# 6. LATEST ORDER PER CUSTOMER
# --------------------------------------------------

latest_window = (
    Window.partitionBy("customer_id")
    .orderBy(
        col("order_date").desc(),
        col("order_id").desc()
    )
)

latest_orders = (
    df.filter(
        col("customer_id").isNotNull() &
        col("order_date").isNotNull()
    )
    .withColumn("order_rank", row_number().over(latest_window))
    .filter(col("order_rank") == 1)
    .select(
        "customer_id",
        "customer_name",
        "order_id",
        "order_date",
        "net_sales",
        "channel"
    )
)

print("\nLATEST ORDER PER CUSTOMER")
latest_orders.show(20, truncate=False)

# --------------------------------------------------
# 7. SAVE WINDOW FUNCTION OUTPUTS
# --------------------------------------------------

output_path = "output/window_functions/"

top_products.write.mode("overwrite").option(
    "header", True
).csv(output_path + "top_products_by_category")

ranked_customers.write.mode("overwrite").option(
    "header", True
).csv(output_path + "top_customers_by_city")

running_revenue.write.mode("overwrite").option(
    "header", True
).csv(output_path + "running_daily_revenue")

latest_orders.write.mode("overwrite").option(
    "header", True
).csv(output_path + "latest_order_per_customer")

print("\nALL WINDOW FUNCTION OUTPUTS SAVED SUCCESSFULLY.")
print("Output folder:", output_path)

print("\n========== MISSION 5 FINISHED ==========\n")

spark.stop()
