
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, to_date

# 1. Start Spark
spark = SparkSession.builder \
    .appName("QuickCart_Mission6_ParquetStorage") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Read Mission 4 transformed sales data
input_path = "output/transformations/sales_details"

sales_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(input_path)

print("\n========== SOURCE DATA ==========")
print("Source record count:", sales_df.count())
sales_df.printSchema()

# 3. Create a month column for partitioning
sales_df = sales_df.withColumn(
    "order_month",
    date_format(to_date(col("order_date")), "yyyy-MM")
)

# 4. Save complete sales data in Parquet format
parquet_path = "output/parquet/sales_details"

sales_df.write \
    .mode("overwrite") \
    .parquet(parquet_path)

print("\nSales data saved in Parquet format.")

# 5. Save another copy partitioned by month
partitioned_path = "output/parquet/sales_by_month"

sales_df.write \
    .mode("overwrite") \
    .partitionBy("order_month") \
    .parquet(partitioned_path)

print("Monthly partitioned data saved.")

# 6. Read the Parquet data back
parquet_df = spark.read.parquet(parquet_path)
partitioned_df = spark.read.parquet(partitioned_path)

print("\n========== PARQUET VERIFICATION ==========")
print("Original record count:", sales_df.count())
print("Parquet record count:", parquet_df.count())
print("Partitioned Parquet record count:", partitioned_df.count())

print("\n========== PARQUET SCHEMA ==========")
parquet_df.printSchema()

print("\n========== AVAILABLE MONTH PARTITIONS ==========")
partitioned_df.select("order_month") \
    .distinct() \
    .orderBy("order_month") \
    .show(20, truncate=False)

print("\n========== SAMPLE PARQUET RECORDS ==========")
parquet_df.show(5, truncate=False)

print("\nMISSION 6 COMPLETED SUCCESSFULLY")

spark.stop()

