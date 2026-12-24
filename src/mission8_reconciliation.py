
from pathlib import Path
from pyspark.sql import SparkSession

# 1. Start Spark
spark = SparkSession.builder \
    .appName("QuickCart_Mission8_Reconciliation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Count records in CSV folders
def count_csv(path):
    return spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(path) \
        .count()

# Find the existing rejected-data folder
def find_rejected_path(dataset):
    candidates = [
        Path("rejected") / dataset,
        Path("output/rejected") / dataset,
        Path("output") / f"rejected_{dataset}"
    ]

    for candidate in candidates:
        if candidate.exists():
            return str(candidate)

    raise FileNotFoundError(
        f"Could not find rejected folder for {dataset}. "
        f"Checked: {candidates}"
    )

# 3. Reconcile source, clean and rejected records
datasets = ["orders", "customers", "products", "payments", "deliveries"]

reconciliation_rows = []

print("\n========== SOURCE DATA RECONCILIATION ==========")

for dataset in datasets:
    source_count = count_csv(f"data/{dataset}.csv")
    clean_count = count_csv(f"output/clean/{dataset}")
    rejected_path = find_rejected_path(dataset)
    rejected_count = count_csv(rejected_path)

    accounted_count = clean_count + rejected_count
    difference = source_count - accounted_count
    status = "PASS" if difference == 0 else "FAIL"

    print(f"\nDataset: {dataset}")
    print("Source records:", source_count)
    print("Accepted records:", clean_count)
    print("Rejected records:", rejected_count)
    print("Accepted + rejected:", accounted_count)
    print("Difference:", difference)
    print("Validation:", status)

    reconciliation_rows.append(
        (dataset, source_count, clean_count,
         rejected_count, accounted_count, difference, status)
    )

# 4. Check integration and transformation counts
print("\n========== PIPELINE RECONCILIATION ==========")

integrated_count = count_csv(
    "output/integrated/orders_with_all_sources"
)

transformed_count = count_csv(
    "output/transformations/sales_details"
)

optimized_count = spark.read.parquet(
    "output/performance/optimized_sales"
).count()

accepted_orders = count_csv("output/clean/orders")

print("Accepted orders:", accepted_orders)
print("Integrated orders:", integrated_count)
print("Transformed sales records:", transformed_count)
print("Optimized sales records (net sales > 1000):", optimized_count)

integration_status = (
    "PASS" if accepted_orders == integrated_count else "FAIL"
)

transformation_status = (
    "PASS" if integrated_count == transformed_count else "FAIL"
)

print("Integration validation:", integration_status)
print("Transformation validation:", transformation_status)

# 5. Check unmatched integration records
print("\n========== UNMATCHED RECORDS ==========")

exception_paths = {
    "Orders without customers":
        "output/integration_exceptions/unmatched_customers",
    "Orders without products":
        "output/integration_exceptions/unmatched_products",
    "Payments without matching orders":
        "output/integration_exceptions/unmatched_payments",
    "Deliveries without matching orders":
        "output/integration_exceptions/unmatched_deliveries"
}

for label, path in exception_paths.items():
    print(label + ":", count_csv(path))

# 6. Print overall totals
total_source = sum(row[1] for row in reconciliation_rows)
total_clean = sum(row[2] for row in reconciliation_rows)
total_rejected = sum(row[3] for row in reconciliation_rows)
total_difference = total_source - total_clean - total_rejected

print("\n========== OVERALL RECONCILIATION ==========")
print("Total source records:", total_source)
print("Total accepted records:", total_clean)
print("Total rejected records:", total_rejected)
print("Total difference:", total_difference)

overall_status = (
    "PASS" if total_difference == 0
    and integration_status == "PASS"
    and transformation_status == "PASS"
    and all(row[6] == "PASS" for row in reconciliation_rows)
    else "FAIL"
)

print("Overall validation:", overall_status)

# 7. Save reconciliation report
report_columns = [
    "dataset",
    "source_records",
    "accepted_records",
    "rejected_records",
    "accounted_records",
    "difference",
    "validation"
]

report_df = spark.createDataFrame(
    reconciliation_rows,
    report_columns
)

report_df.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("reports/reconciliation")

print("\nReconciliation report saved to: reports/reconciliation")

if overall_status == "PASS":
    print("\nMISSION 8 COMPLETED SUCCESSFULLY")
else:
    print("\nMISSION 8 NEEDS INVESTIGATION")

spark.stop()
