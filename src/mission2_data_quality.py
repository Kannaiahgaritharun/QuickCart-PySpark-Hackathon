
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, count, concat_ws, trim, upper, expr
)
from pyspark.sql.window import Window
from functools import reduce

# ==========================================
# MISSION 2: DATA QUALITY AND CLEANSING
# ==========================================

spark = SparkSession.builder \
    .appName("QuickCart Mission 2 - Data Quality") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n===== MISSION 2: DATA QUALITY =====")


# Read CSV files as strings to preserve original values
files = {
    "orders": "data/orders.csv",
    "customers": "data/customers.csv",
    "products": "data/products.csv",
    "payments": "data/payments.csv",
    "deliveries": "data/deliveries.csv"
}

data = {
    name: spark.read.option("header", True)
                    .option("inferSchema", False)
                    .csv(path)
    for name, path in files.items()
}


# Dataset-specific validation rules
rules = {
    "orders": {
        "keys": ["order_id", "product_id"],
        "dates": ["order_date"],
        "numbers": ["quantity", "unit_price", "discount"]
    },
    "customers": {
        "keys": ["customer_id"],
        "dates": ["registration_date"],
        "numbers": []
    },
    "products": {
        "keys": ["product_id"],
        "dates": [],
        "numbers": ["list_price"]
    },
    "payments": {
        "keys": ["payment_id", "order_id"],
        "dates": ["payment_date"],
        "numbers": ["payment_amount"]
    },
    "deliveries": {
        "keys": ["delivery_id", "order_id"],
        "dates": ["dispatch_date", "delivery_date"],
        "numbers": []
    }
}


def cleanse_dataset(name, df, rule):

    print(f"\n===== CHECKING {name.upper()} =====")

    issues = []

    # 1. Check missing business keys
    for key in rule["keys"]:
        issues.append(
            when(
                col(key).isNull() | (trim(col(key)) == ""),
                lit(f"MISSING_{key.upper()}")
            )
        )

    # 2. Check duplicate business keys
    duplicate_window = Window.partitionBy(*rule["keys"])

    df = df.withColumn(
        "_duplicate_count",
        count("*").over(duplicate_window)
    )

    issues.append(
        when(
            col("_duplicate_count") > 1,
            lit("DUPLICATE_BUSINESS_KEY")
        )
    )

    # 3. Check numeric values
    for column in rule["numbers"]:

        numeric_value = expr(
            f"try_cast(`{column}` AS DOUBLE)"
        )

        issues.append(
            when(
                col(column).isNotNull()
                & (trim(col(column)) != "")
                & numeric_value.isNull(),
                lit(f"INVALID_{column.upper()}_FORMAT")
            )
        )

        if column == "quantity":
            issues.append(
                when(
                    numeric_value.isNotNull() & (numeric_value <= 0),
                    lit("INVALID_QUANTITY")
                )
            )

        elif column in ["unit_price", "list_price", "payment_amount"]:
            issues.append(
                when(
                    numeric_value.isNotNull() & (numeric_value <= 0),
                    lit(f"INVALID_{column.upper()}")
                )
            )

    # 4. Check discount against gross line amount
    if name == "orders":
        quantity = expr("try_cast(quantity AS DOUBLE)")
        price = expr("try_cast(unit_price AS DOUBLE)")
        discount = expr("try_cast(discount AS DOUBLE)")

        issues.append(
            when(
                discount.isNotNull() & (discount < 0),
                lit("NEGATIVE_DISCOUNT")
            )
        )

        issues.append(
            when(
                quantity.isNotNull()
                & price.isNotNull()
                & discount.isNotNull()
                & (discount > quantity * price),
                lit("DISCOUNT_EXCEEDS_GROSS_AMOUNT")
            )
        )

    # 5. Check date formats
    for date_column in rule["dates"]:

        parsed_date = expr(
            f"try_cast(`{date_column}` AS DATE)"
        )

        issues.append(
            when(
                col(date_column).isNotNull()
                & (trim(col(date_column)) != "")
                & parsed_date.isNull(),
                lit(f"INVALID_{date_column.upper()}")
            )
        )

    # 6. Combine all rejection reasons
    df = df.withColumn(
        "rejection_reason",
        concat_ws(", ", *issues)
    )

    # Separate clean and rejected records
    rejected = df.filter(col("rejection_reason") != "")

    clean = df.filter(col("rejection_reason") == "")

    # Remove helper column
    clean = clean.drop("_duplicate_count")
    rejected = rejected.drop("_duplicate_count")

    print("Source records:", df.count())
    print("Clean records:", clean.count())
    print("Rejected records:", rejected.count())

    # Report rejection counts by issue
    print("\nRejection reasons:")

    rejected.selectExpr(
        "explode(split(rejection_reason, ', ')) AS issue"
    ).groupBy("issue").count().orderBy(
        col("count").desc()
    ).show(truncate=False)

    # Save clean and rejected records
    clean.write.mode("overwrite").option(
        "header", True
    ).csv(f"output/clean/{name}")

    rejected.write.mode("overwrite").option(
        "header", True
    ).csv(f"rejected/{name}")

    return clean, rejected


# Run cleansing for all five datasets
clean_data = {}
rejected_data = {}

for name, df in data.items():

    clean, rejected = cleanse_dataset(
        name, df, rules[name]
    )

    clean_data[name] = clean
    rejected_data[name] = rejected


# 7. Review category values
print("\n===== CATEGORY VALUE REVIEW =====")

category_columns = {
    "orders": ["channel"],
    "customers": ["customer_segment"],
    "products": ["category", "brand"],
    "payments": ["payment_method", "payment_status"],
    "deliveries": ["delivery_status", "courier_partner"]
}

for dataset, columns in category_columns.items():

    for column in columns:

        print(f"\n{dataset.upper()} - {column}")

        data[dataset].select(
            upper(trim(col(column))).alias("category_value")
        ).groupBy("category_value").count().orderBy(
            col("count").desc()
        ).show(50, truncate=False)


print("\n===== MISSION 2 INITIAL CLEANSING COMPLETED =====")

spark.stop()
