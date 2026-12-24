
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, broadcast
from time import perf_counter

# 1. Start Spark
spark = SparkSession.builder \
    .appName("QuickCart_Mission7_Performance") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Read Parquet datasets
sales_path = "output/parquet/sales_details"
products_path = "output/clean/products"

sales_df = spark.read.parquet(sales_path)

products_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(products_path)

print("\n========== DATASET INFORMATION ==========")
print("Sales records:", sales_df.count())
print("Product records:", products_df.count())

# 3. INEFFICIENT APPROACH
# Read all columns, join first, filter afterward.

print("\n========== INEFFICIENT APPROACH ==========")

start_time = perf_counter()

inefficient_df = sales_df.join(
    products_df,
    on="product_id",
    how="inner"
).filter(
    col("net_sales") > 1000
)

inefficient_count = inefficient_df.count()

inefficient_time = perf_counter() - start_time

print("Inefficient result count:", inefficient_count)
print("Inefficient execution time:", round(inefficient_time, 3), "seconds")

print("\nInefficient execution plan:")
inefficient_df.explain(mode="formatted")

# 4. OPTIMIZED APPROACH
# Select only required columns and filter before joining.
# Broadcast the smaller product dataset.

print("\n========== OPTIMIZED APPROACH ==========")

start_time = perf_counter()

sales_filtered = sales_df.filter(
    col("net_sales") > 1000
).select(
    "order_id",
    "product_id",
    "net_sales",
    "category"
)

products_selected = products_df.select(
    "product_id",
    "product_name",
    "brand"
)

optimized_df = sales_filtered.join(
    broadcast(products_selected),
    on="product_id",
    how="inner"
)

optimized_count = optimized_df.count()

optimized_time = perf_counter() - start_time

print("Optimized result count:", optimized_count)
print("Optimized execution time:", round(optimized_time, 3), "seconds")

print("\nOptimized execution plan:")
optimized_df.explain(mode="formatted")

# 5. Compare results
print("\n========== PERFORMANCE COMPARISON ==========")

print("Inefficient result count:", inefficient_count)
print("Optimized result count:", optimized_count)

if inefficient_count == optimized_count:
    print("VALIDATION PASSED: Both approaches return the same row count.")
else:
    print("VALIDATION WARNING: Result counts are different.")

print("\nInefficient time:", round(inefficient_time, 3), "seconds")
print("Optimized time:", round(optimized_time, 3), "seconds")

# 6. Display optimized sample
print("\n========== OPTIMIZED DATA SAMPLE ==========")
optimized_df.show(5, truncate=False)

# 7. Save optimized result
output_path = "output/performance/optimized_sales"

optimized_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("\nOptimized output saved to:", output_path)
print("\nMISSION 7 COMPLETED SUCCESSFULLY")

spark.stop()
