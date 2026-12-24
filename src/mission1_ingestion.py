
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when

# ==========================================
# MISSION 1: DISTRIBUTED DATA INGESTION
# ==========================================

# STEP 1: Create SparkSession
spark = SparkSession.builder \
    .appName("QuickCart Data Processing") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n===== QUICKCART DATA INGESTION =====")
print("Spark Version:", spark.version)


# STEP 2: Read all five CSV datasets
orders = spark.read.csv("data/orders.csv", header=True, inferSchema=True)
customers = spark.read.csv("data/customers.csv", header=True, inferSchema=True)
products = spark.read.csv("data/products.csv", header=True, inferSchema=True)
payments = spark.read.csv("data/payments.csv", header=True, inferSchema=True)
deliveries = spark.read.csv("data/deliveries.csv", header=True, inferSchema=True)

datasets = {
    "ORDERS": orders,
    "CUSTOMERS": customers,
    "PRODUCTS": products,
    "PAYMENTS": payments,
    "DELIVERIES": deliveries
}

print("\nAll five CSV files loaded successfully!")


# STEP 3: Inspect schemas
print("\n===== SCHEMA INSPECTION =====")

for name, df in datasets.items():
    print(f"\n{name} SCHEMA")
    df.printSchema()


# STEP 4: Display record counts
print("\n===== DATASET RECORD COUNTS =====")

for name, df in datasets.items():
    print(f"{name}: {df.count()}")


# STEP 5: Check NULL values
print("\n===== NULL VALUE REPORT =====")

for name, df in datasets.items():
    print(f"\n{name} - Missing Values")

    null_report = df.select([
        sum(
            when(col(column).isNull(), 1).otherwise(0)
        ).alias(column)
        for column in df.columns
    ])

    null_report.show(truncate=False)


# STEP 6: Stop SparkSession
print("\nMission 1 ingestion, schema and null checks completed!")

spark.stop()
