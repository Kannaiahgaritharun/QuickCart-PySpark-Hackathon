
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, max as spark_max,
    min as spark_min, collect_set, concat_ws
)

# --------------------------------------------------
# 1. START SPARK
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("QuickCart_Mission3_Integration")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\n========== MISSION 3: DATA INTEGRATION ==========\n")

# --------------------------------------------------
# 2. READ CLEAN DATASETS
# --------------------------------------------------

base_path = "output/clean/"

orders = spark.read.option("header", True).option(
    "inferSchema", True
).csv(base_path + "orders")

customers = spark.read.option("header", True).option(
    "inferSchema", True
).csv(base_path + "customers")

products = spark.read.option("header", True).option(
    "inferSchema", True
).csv(base_path + "products")

payments = spark.read.option("header", True).option(
    "inferSchema", True
).csv(base_path + "payments")

deliveries = spark.read.option("header", True).option(
    "inferSchema", True
).csv(base_path + "deliveries")

# Remove the quality-report column from integration inputs
orders = orders.drop("rejection_reason")
customers = customers.drop("rejection_reason")
products = products.drop("rejection_reason")
payments = payments.drop("rejection_reason")
deliveries = deliveries.drop("rejection_reason")

# --------------------------------------------------
# 3. DISPLAY SOURCE COUNTS
# --------------------------------------------------

source_counts = {
    "Orders": orders.count(),
    "Customers": customers.count(),
    "Products": products.count(),
    "Payments": payments.count(),
    "Deliveries": deliveries.count()
}

print("SOURCE DATASET COUNTS")
for name, total in source_counts.items():
    print(f"{name}: {total}")

# --------------------------------------------------
# 4. CHECK DUPLICATE MASTER KEYS
# --------------------------------------------------

duplicate_customers = (
    customers.groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
)

duplicate_products = (
    products.groupBy("product_id")
    .count()
    .filter(col("count") > 1)
)

duplicate_customers.write.mode("overwrite").option(
    "header", True
).csv("output/integration_exceptions/duplicate_customers")

duplicate_products.write.mode("overwrite").option(
    "header", True
).csv("output/integration_exceptions/duplicate_products")

# Do not join ambiguous master keys
valid_customer_keys = duplicate_customers.select("customer_id")
valid_product_keys = duplicate_products.select("product_id")

unique_customers = customers.join(
    valid_customer_keys, "customer_id", "left_anti"
)

unique_products = products.join(
    valid_product_keys, "product_id", "left_anti"
)

# --------------------------------------------------
# 5. FIND UNMATCHED RECORDS
# --------------------------------------------------

unmatched_customers = orders.join(
    unique_customers.select("customer_id"),
    "customer_id",
    "left_anti"
)

unmatched_products = orders.join(
    unique_products.select("product_id"),
    "product_id",
    "left_anti"
)

unmatched_payments = payments.join(
    orders.select("order_id").distinct(),
    "order_id",
    "left_anti"
)

unmatched_deliveries = deliveries.join(
    orders.select("order_id").distinct(),
    "order_id",
    "left_anti"
)

exception_path = "output/integration_exceptions/"

unmatched_customers.write.mode("overwrite").option(
    "header", True
).csv(exception_path + "unmatched_customers")

unmatched_products.write.mode("overwrite").option(
    "header", True
).csv(exception_path + "unmatched_products")

unmatched_payments.write.mode("overwrite").option(
    "header", True
).csv(exception_path + "unmatched_payments")

unmatched_deliveries.write.mode("overwrite").option(
    "header", True
).csv(exception_path + "unmatched_deliveries")

# --------------------------------------------------
# 6. AGGREGATE PAYMENTS BY ORDER
# --------------------------------------------------

payment_summary = payments.groupBy("order_id").agg(
    count("payment_id").alias("payment_count"),
    spark_sum("payment_amount").alias("total_payment_amount"),
    concat_ws(", ", collect_set("payment_status")).alias(
        "payment_statuses"
    ),
    spark_max("payment_date").alias("latest_payment_date")
)

# --------------------------------------------------
# 7. AGGREGATE DELIVERIES BY ORDER
# --------------------------------------------------

delivery_summary = deliveries.groupBy("order_id").agg(
    count("delivery_id").alias("delivery_count"),
    concat_ws(", ", collect_set("delivery_status")).alias(
        "delivery_statuses"
    ),
    concat_ws(", ", collect_set("courier_partner")).alias(
        "courier_partners"
    ),
    spark_min("dispatch_date").alias("first_dispatch_date"),
    spark_max("delivery_date").alias("latest_delivery_date")
)

# --------------------------------------------------
# 8. JOIN ALL FIVE DATASETS
# --------------------------------------------------

customer_data = unique_customers.select(
    "customer_id",
    "customer_name",
    "email",
    col("city").alias("customer_city"),
    "customer_segment"
)

product_data = unique_products.select(
    "product_id",
    "product_name",
    "category",
    "brand",
    "list_price"
)

integrated = orders.join(
    customer_data, "customer_id", "left"
)

integrated = integrated.join(
    product_data, "product_id", "left"
)

integrated = integrated.join(
    payment_summary, "order_id", "left"
)

integrated = integrated.join(
    delivery_summary, "order_id", "left"
)

# --------------------------------------------------
# 9. VERIFY JOIN RESULTS
# --------------------------------------------------

print("\nJOIN VALIDATION")
print("Orders before joins:", orders.count())
print("Integrated rows:", integrated.count())

if orders.count() == integrated.count():
    print("SUCCESS: Joins did not multiply order rows.")
else:
    print("WARNING: Row counts changed. Investigate joins.")

print("\nUNMATCHED RECORD COUNTS")
print("Orders without customer:", unmatched_customers.count())
print("Orders without product:", unmatched_products.count())
print("Payments without matching order:", unmatched_payments.count())
print("Deliveries without matching order:", unmatched_deliveries.count())

print("\nDUPLICATE MASTER KEY COUNTS")
print("Duplicate customer IDs:", duplicate_customers.count())
print("Duplicate product IDs:", duplicate_products.count())

# --------------------------------------------------
# 10. SAVE INTEGRATED DATASET
# --------------------------------------------------

integrated.write.mode("overwrite").option(
    "header", True
).csv("output/integrated/orders_with_all_sources")

print("\nIntegrated dataset saved successfully.")
print("Output: output/integrated/orders_with_all_sources")

print("\nINTEGRATED DATASET PREVIEW")
integrated.show(10, truncate=False)

print("\nINTEGRATED DATASET SCHEMA")
integrated.printSchema()

print("\n========== MISSION 3 FINISHED ==========\n")

spark.stop()
