# QuickCart – Large-Scale E-Commerce Data Processing Using PySpark

## 1. Project Overview

QuickCart is a multi-channel e-commerce data engineering project developed as part of the Day 05 Model Hackathon.

QuickCart receives large volumes of order, customer, product, payment, and delivery information through its website and mobile application.

As the business grows, its existing Pandas-based processing approach faces performance limitations, memory issues, and inconsistent reporting.

To address these challenges, this project implements a scalable data processing pipeline using **Python and Apache PySpark**.

The solution processes multiple source datasets, performs data cleansing and integration, generates business analytics, stores curated data in Parquet format, investigates performance bottlenecks, and validates the results through reconciliation.

The primary objective is to develop a reliable, repeatable, and scalable e-commerce data processing workflow.

## 2. Business Problem

The existing e-commerce data processing system faces several challenges:

- Large data volumes make traditional Pandas processing slow.
- Processing large datasets can create memory pressure.
- Customer, product, order, payment, and delivery information is maintained in separate datasets.
- Missing, duplicate, and invalid records affect data quality.
- Unmatched customer and product references create integration problems.
- Joining multiple datasets can unexpectedly multiply records.
- Payment and delivery information may be missing or inconsistent.
- Generating accurate business reports requires complex processing.

### Proposed Solution

Build a centralized PySpark-based data processing pipeline that:

- Processes large datasets using distributed DataFrames.
- Cleans and standardizes source information.
- Integrates multiple business datasets.
- Generates sales and customer analytics.
- Uses optimized storage and processing techniques.
- Validates data accuracy through reconciliation.
- Supports repeatable and automated execution.

## 3. Project Architecture

The project follows a structured data engineering architecture.

```text
                  QUICKCART
             E-COMMERCE PLATFORM
                       |
          +------------+------------+
          |                         |
      WEBSITE                    MOBILE APP
          |                         |
          +------------+------------+
                       |
                 SOURCE DATA
                       |
       +---------------+---------------+
       |        |        |       |      |
     Orders  Customers Products Payments Deliveries
       |        |        |       |      |
       +--------+--------+-------+------+
                       |
                       v
              DATA INGESTION
              (PySpark / CSV)
                       |
                       v
             DATA QUALITY CHECKS
                       |
              +--------+--------+
              |                 |
              v                 v
          CLEAN DATA       REJECTED DATA
              |
              v
          DATA INTEGRATION
         (Joins and Mapping)
              |
              v
        DATA TRANSFORMATION
        (Sales and Metrics)
              |
              v
          DATA ANALYTICS
         (Window Functions)
              |
              v
          PARQUET STORAGE
         (Partitioned Data)
              |
              v
       PERFORMANCE OPTIMIZATION
              |
              v
         DATA RECONCILIATION
              |
              v
        AUTOMATED PIPELINE
              |
       +------+-------+
       |              |
       v              v
 BUSINESS OUTPUTS   REPORTS
       |              |
       +------+-------+
              |
              v
       ANALYTICS-READY DATA
```

### Architecture Components

| Layer | Responsibility |
|---|---|
| Source Layer | Collect e-commerce CSV datasets |
| Ingestion Layer | Read datasets using PySpark |
| Quality Layer | Validate, cleanse, and reject invalid records |
| Integration Layer | Join orders, customers, products, payments, and deliveries |
| Transformation Layer | Calculate business metrics and aggregations |
| Analytics Layer | Apply ranking and window functions |
| Storage Layer | Store curated datasets in Parquet format |
| Optimization Layer | Improve Spark execution performance |
| Validation Layer | Reconcile source and processed records |
| Orchestration Layer | Automate the complete processing workflow |

## 4. Input Datasets

The project uses five synthetic CSV datasets.

| Dataset | Purpose | Important Columns |
|---|---|---|
| orders.csv | Order-line information | order_id, order_date, customer_id, product_id, quantity, unit_price, discount, channel, city |
| customers.csv | Customer master | customer_id, customer_name, email, city, customer_segment, registration_date |
| products.csv | Product master | product_id, product_name, category, brand, list_price, active_flag |
| payments.csv | Payment information | payment_id, order_id, payment_date, payment_method, payment_amount, payment_status |
| deliveries.csv | Delivery information | delivery_id, order_id, dispatch_date, delivery_date, delivery_status, courier_partner |

### Dataset Volume

| Dataset | Records |
|---|---:|
| Orders | 100,000 |
| Customers | 12,000 |
| Products | 2,500 |
| Payments | 92,000 |
| Deliveries | 88,000 |
| **Total** | **294,500** |

The datasets contain intentionally introduced data quality issues to simulate practical business scenarios.

## 5. Data Processing Rules

The pipeline follows important business validation rules:

- Required business keys must be available.
- Quantity must be a positive integer.
- Unit price must be greater than zero.
- Discount must be between zero and the gross line amount.
- Date fields must be converted into valid date or timestamp formats.
- Duplicate records must be investigated using appropriate business keys.
- Missing or unmatched payment and delivery information must be retained for reconciliation.

### Sales Calculation

Gross amount:

`quantity × unit_price`

Net sales:

`(quantity × unit_price) − discount`

These calculations are used to generate consistent sales and revenue metrics.

## 6. Project Missions

The project is divided into nine technical missions.

### Mission 1 – Distributed Data Ingestion

- Create a SparkSession.
- Read all five CSV datasets.
- Inspect schemas and data types.
- Calculate record counts.
- Identify null and malformed values.

**Expected outcome:** Source datasets successfully ingested and profiled using PySpark.

### Mission 2 – Data Quality and Cleansing

- Identify missing values.
- Validate business keys.
- Detect invalid numerical values.
- Identify duplicate and inconsistent records.
- Separate accepted and rejected records.
- Generate data quality summaries.

**Implemented result:**
- Source records: 294,500
- Accepted records: 294,481
- Rejected records: 19

### Mission 3 – Multi-Source Data Integration

- Integrate order and customer information.
- Join product master data.
- Integrate payment information.
- Integrate delivery information.
- Identify unmatched customer and product keys.
- Detect unmatched payment and delivery records.
- Check join multiplication.

**Implemented result:** 99,984 integrated order records, with unmatched records preserved for investigation.

### Mission 4 – Advanced Data Transformations

- Calculate gross amount, discount amount, and net sales.
- Generate daily revenue summaries.
- Generate monthly revenue summaries.
- Calculate category-wise performance.
- Calculate sales channel performance.
- Calculate customer lifetime spending.
- Identify repeat customers.
- Calculate delivery duration.

**Implemented result:** Generated sales details and multiple business aggregation datasets.

### Mission 5 – Window Functions

Apply Spark SQL Window functions for advanced analytics.

- Rank the top three products within each category.
- Rank the top five customers within each city.
- Calculate running daily revenue.
- Identify the latest order for every customer.

Important concepts:

- `partitionBy()`
- `orderBy()`
- `dense_rank()`
- `row_number()`
- Running aggregations

### Mission 6 – Partitioned Parquet Storage

- Convert curated sales data into Parquet.
- Partition monthly sales data.
- Read saved Parquet data.
- Validate schema and record counts.

**Implemented result:** Stored and verified 99,984 sales records, with monthly partitions covering 12 months.

### Mission 7 – Performance Investigation

Investigate and optimize Spark execution.

- Inspect physical execution plans using `explain()`.
- Compare inefficient and optimized processing approaches.
- Apply early filtering.
- Apply column pruning.
- Use broadcast joins for smaller reference datasets.
- Compare execution times and output counts.

**Implemented result:**

Both processing approaches returned 99,341 qualifying records.

The optimized approach was approximately 65.2% faster in the recorded local test.

### Mission 8 – Data Reconciliation

- Compare source record counts.
- Compare accepted and rejected records.
- Validate integrated records.
- Validate transformed records.
- Check unmatched keys.
- Generate reconciliation reports.

**Implemented result:**
- Source records: 294,500
- Accepted records: 294,481
- Rejected records: 19
- Reconciliation difference: 0
- Overall validation: PASS

### Mission 9 – Repeatable Automated Pipeline

- Organize processing logic into separate Python scripts.
- Execute Missions 1–8 sequentially.
- Use Python subprocess for orchestration.
- Maintain execution logs.
- Stop execution when a mission fails.
- Support repeatable batch execution without duplicating generated outputs.

**Implemented result:** The complete pipeline was successfully executed twice, with all eight processing scripts completing successfully in both runs.

## 7. Business Analytics Outputs

The project generates analytics-ready datasets to support business reporting and decision-making.

| Business Output | Purpose |
|---|---|
| Daily Net Sales | Understand daily revenue trends |
| Monthly Net Sales | Analyze monthly performance |
| Category Performance | Identify revenue by product category |
| Channel Performance | Compare sales across channels |
| Top Products | Identify leading products within categories |
| Top Customers | Identify high-spending customers by city |
| Customer Spending | Calculate customer order counts and spending |
| Latest Customer Orders | Identify each customer's latest order |
| Payment Analysis | Understand payment records and unmatched payments |
| Delivery Analysis | Calculate delivery duration and delivery status |
| Data Quality Report | Understand rejected records and quality issues |
| Reconciliation Report | Validate processing accuracy |

## 8. Data Quality and Reconciliation Results

The implemented pipeline produced the following results:

| Validation Metric | Result |
|---|---:|
| Total source records | 294,500 |
| Accepted records | 294,481 |
| Rejected records | 19 |
| Integrated order records | 99,984 |
| Transformed sales records | 99,984 |
| Optimized sales records | 99,341 |
| Monthly partitions | 12 |
| Reconciliation difference | 0 |
| Validation status | PASS |

These results demonstrate successful record-level reconciliation for the implemented processing stages.

## 9. Performance and Engineering Considerations

The project investigates practical Spark engineering challenges.

Important areas include:

- Data skew and uneven partition distribution.
- Too many small output files.
- Unexpected row multiplication after joins.
- Executor memory pressure.
- Slow joins and join strategy selection.
- Null and malformed values.
- Incorrect aggregations caused by duplicated rows.
- Duplicate outputs after repeated execution.

The core implementation includes performance comparison, join validation, data cleansing, and repeatable execution. Additional advanced extensions such as SCD Type 2, watermark-based incremental processing, and schema evolution can be developed as future enhancements.

## 10. Technology Stack

| Technology | Usage |
|---|---|
| Python | Application and pipeline development |
| Apache PySpark | Distributed data processing |
| SparkSession | Spark application initialization |
| Spark DataFrames | Data manipulation |
| Spark SQL | Queries and aggregations |
| Window Functions | Advanced analytics |
| CSV | Source data format |
| Parquet | Curated data storage |
| Python subprocess | Pipeline orchestration |
| Logging | Execution monitoring |
| Git | Version control |
| GitHub | Project collaboration and source management |

## 11. Project Folder Structure

```text
QuickCart_PySpark_Project/
│
├── data/
│   ├── orders.csv
│   ├── customers.csv
│   ├── products.csv
│   ├── payments.csv
│   └── deliveries.csv
│
├── src/
│   ├── mission1_ingestion.py
│   ├── mission2_data_quality.py
│   ├── mission3_integration.py
│   ├── mission4_transformations.py
│   ├── mission5_window_functions.py
│   ├── mission6_parquet_storage.py
│   ├── mission7_performance_optimization.py
│   ├── mission8_reconciliation.py
│   └── mission9_pipeline.py
│
├── output/
│   ├── integrated/
│   ├── integration_exceptions/
│   ├── transformations/
│   ├── window_functions/
│   ├── parquet/
│   └── performance/
│
├── rejected/
│
├── reports/
│   ├── reconciliation/
│   └── pipeline_logs/
│
├── requirements.txt
├── .gitignore
└── README.md
```

### Folder Description

- `data/` – Stores all five source datasets.
- `src/` – Contains the nine PySpark processing scripts.
- `output/` – Stores integrated, transformed, analytical, and optimized data.
- `rejected/` – Stores records rejected during data quality checks.
- `reports/` – Contains reconciliation reports and pipeline logs.
- `requirements.txt` – Contains required Python dependencies.
- `.gitignore` – Excludes virtual environments and generated files from Git.

Generated output directories are recreated by pipeline execution and are not committed to the repository.

## 12. Installation and Execution

### Step 1 – Clone the repository

```bash
git clone https://github.com/Kannaiahgaritharun/QuickCart-PySpark-Hackathon.git

cd QuickCart-PySpark-Hackathon
```

### Step 2 – Create a virtual environment

```bash
python3 -m venv .venv
```

Activate the environment:

**macOS / Linux**

```bash
source .venv/bin/activate
```

**Windows**

```bash
.venv\Scripts\activate
```

### Step 3 – Install dependencies

```bash
python -m pip install -r requirements.txt
```

### Step 4 – Execute the complete pipeline

```bash
python src/mission9_pipeline.py
```

The pipeline automatically executes Missions 1–8 in sequence.

### Step 5 – Verify results

After execution, check:

- `output/` for processed datasets.
- `rejected/` for invalid records.
- `reports/reconciliation/` for validation reports.
- `reports/pipeline_logs/` for execution logs.

## 13. Expected Final Deliverables

The project deliverables include:

- PySpark source code with clearly separated processing stages.
- Five source CSV datasets.
- Cleaned and rejected data outputs.
- Integrated e-commerce dataset.
- Business transformation and analytics outputs.
- Partitioned Parquet datasets.
- Performance investigation and comparison.
- Data quality reports.
- Reconciliation reports.
- Automated pipeline and execution logs.
- Project architecture and workflow documentation.
- GitHub repository containing the project source code.

## 14. Conclusion

QuickCart demonstrates how Apache PySpark can be used to develop a scalable e-commerce data engineering pipeline.

The solution covers the complete data processing lifecycle, including ingestion, cleansing, integration, transformation, analytical processing, Parquet storage, performance optimization, reconciliation, and automated execution.

By applying distributed data processing and structured validation techniques, the project provides a foundation for handling growing e-commerce data volumes and generating reliable business analytics.

## 15. GitHub Repository

**Project Name:** QuickCart – Large-Scale E-Commerce Data Processing Using PySpark

**GitHub Repository:** https://github.com/Kannaiahgaritharun/QuickCart-PySpark-Hackathon

**Project Domain:** Data Engineering and E-Commerce Analytics

**Project Type:** Team Model Hackathon – Day 05

**Technology:** Python and Apache PySpark

