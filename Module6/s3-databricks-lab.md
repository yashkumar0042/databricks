# **Databricks end-to-end ELT pipeline using AWS S3**

In this hands-on lab, we will create a real-world **Order Sales ELT Pipeline** using AWS S3, PySpark, Delta Lake, Unity Catalog, Medallion Architecture and Databricks Lakeflow Jobs (Workflows).

The pipeline will execute **on demand (ad hoc)** rather than on a schedule.

Since your AWS S3 connection is already configured, we will directly use the S3 bucket to ingest the data without repeating the IAM role and storage credential setup.

## **1. Solution architecture**

**Databricks Lakeflow Jobs — Run Now**

### **Technologies used**

| Component          | Technology               |
| ------------------ | ------------------------ |
| Source system      | AWS S3                   |
| Source file format | CSV                      |
| Processing engine  | Apache Spark / PySpark   |
| Storage format     | Delta Lake               |
| Data architecture  | Medallion Architecture   |
| Governance         | Unity Catalog            |
| Data quality       | PySpark validation rules |
| Orchestration      | Databricks Lakeflow Jobs |
| Execution mode     | Ad hoc / On demand       |
| Loading strategy   | Full snapshot refresh    |

### **Why is this an ELT pipeline?**

| Stage     | Operation                                                |
| --------- | -------------------------------------------------------- |
| Extract   | Read CSV data from AWS S3                                |
| Load      | Load raw data into the Bronze Delta table                |
| Transform | Apply DQ checks, cleansing and transformations in Silver |
| Serve     | Aggregate business-ready data into Gold                  |

Unlike ETL, we are loading the raw business data into Databricks before performing the main transformations.

For this lab, I am using a **full-refresh snapshot strategy**. Running the same file multiple times will not create duplicate records in the target tables. Each successful execution replaces the previous snapshot. An incremental historical pipeline would require a different loading strategy, such as `MERGE INTO` or `COPY INTO`.

## **2. Download ready-to-execute notebooks and dataset**

I have created the sample CSV and complete Databricks notebooks in importable source format.

**Complete Databricks ELT Lab**

3 Python notebooks, 1 SQL notebook, CSV dataset and README

Download complete project ZIP

Individual files:

| File                                  | Download         |
| ------------------------------------- | ---------------- |
| Sample CSV dataset                    | orders.csv⁠      |
| Bronze ingestion notebook             | 01_bronze.py⁠    |
| Silver DQ and transformation notebook | 02_silver.py⁠    |
| Gold aggregation notebook             | 03_gold.py⁠      |
| SQL validation notebook               | 04_validate.sql⁠ |
| Project instructions                  | README.md⁠       |

## **3. Understanding the source dataset**

We will use an e-commerce orders dataset containing both valid and intentionally invalid records.

### **CSV file structure**

```
order_id,customer_id,order_date,city,category,quantity,unit_price,status
O1001,C001,2026-12-01,bengaluru,electronics,2,1000,completed
O1002,C002,2026-12-01,Delhi,grocery,3,200,COMPLETED
O1003,C001,2026-12-02,BENGALURU,Electronics,1,1500,Completed
O1004,C003,2026-12-02,Mumbai,fashion,2,750,pending
O1005,C004,2026-12-03,Delhi,grocery,1,400,cancelled
O1006,C005,2026-12-03,mumbai,FASHION,3,500,completed
O1007,C006,2026-12-04,bengaluru,grocery,2,300,completed
O1008,,2026-12-04,Delhi,grocery,1,100,completed
O1009,C008,2026-12-04,Mumbai,fashion,-2,500,completed
O1010,C009,2026-12-05,Delhi,electronics,2,abc,completed
O1011,C010,2026-02-30,Mumbai,grocery,1,200,completed
O1012,C011,2026-12-05,Delhi,fashion,1,800,unknown
O1013,C012,2026-12-05,Bengaluru,grocery,1,250,completed
O1013,C012,2026-12-05,Bengaluru,grocery,1,250,completed
```

### **Intentional data quality issues**

| Order ID | Data quality issue                 |
| -------- | ---------------------------------- |
| O1008    | Customer ID is missing             |
| O1009    | Quantity is negative               |
| O1010    | Price contains a non-numeric value |
| O1011    | Invalid calendar date              |
| O1012    | Invalid order status               |
| O1013    | Duplicate order ID                 |
| O1013    | Duplicate order ID                 |

Both occurrences of the duplicate order will be rejected because we do not have a reliable business rule to decide which one should be retained.

Source records

# **14**

Valid records

# **7**

Invalid records

# **7**

50% DQ passed50% DQ failed

# **Phase 1: Environment setup**

## **4. Upload CSV file into AWS S3**

Open AWS Console → S3 → Your existing bucket.

Create a folder named `elt-demo` and upload the downloaded `orders.csv` file.

**your-s3-bucket**

elt-demo

orders.csv

Your S3 URI will look like this:

```
s3://your-s3-bucket/elt-demo/orders.csv
```

Copy the actual S3 URI. We will pass this dynamically to the pipeline.

## **5. Verify S3 connectivity from Databricks**

Create a temporary Python notebook and execute the following.

```
s3_path = "s3://your-s3-bucket/elt-demo/orders.csv"df = (    spark.read    .option("header", "true")    .csv(s3_path))display(df)
```

### **Expected output**

All 14 records should be displayed.

If the connection fails with `PERMISSION_DENIED`, verify that your Databricks execution identity has `READ FILES` permission on the Unity Catalog external location covering this S3 path.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **6. Create the Bronze, Silver and Gold schemas**

First, check the available catalogs.

```
SHOW CATALOGS;
```

For this demonstration, I am using the `workspace` catalog. Replace it with your existing writable catalog if necessary.

```
CREATE SCHEMA IF NOT EXISTS workspace.bronze;

CREATE SCHEMA IF NOT EXISTS workspace.silver;

CREATE SCHEMA IF NOT EXISTS workspace.gold;
```

These commands are also included in the Bronze notebook, so executing them separately is optional.

### **Unity Catalog hierarchy**

**workspace** (Catalog)

**bronze**

orders_raw

**silver**

orders_clean

orders_rejected

orders_dq_summary

**gold**

sales_summary

All five tables will be created automatically as managed Delta tables when the pipeline executes.

## **7. Import the Databricks notebooks**

Download and extract the ZIP file provided above.

Inside Databricks:

1. Open **Workspace**.
2. Create a folder named `S3_ELT_Pipeline`.
3. Open the folder and select **Import**.
4. Import the three Python files and the SQL validation file.
5. Attach supported Unity Catalog-enabled compute, such as serverless compute where available.

The Python files already contain the Databricks notebook source header and cell separators, so they can be imported as notebooks.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



# **Phase 2: Bronze layer implementation**

## **8. Notebook 01 — Bronze ingestion**

**Notebook name:** `01_bronze`

### **Objective**

- Read CSV data from AWS S3.
- Retain original source values.
- Validate the CSV header.
- Add technical audit columns.
- Store the data in a Bronze Delta table.

### **Cell 1: Import libraries and create parameters**

```
from pyspark.sql import functions as Fdbutils.widgets.text("catalog", "workspace")dbutils.widgets.text(    "s3_path",    "s3://your-s3-bucket/elt-demo/orders.csv")dbutils.widgets.text("run_id", "manual-demo")catalog = dbutils.widgets.get("catalog")s3_path = dbutils.widgets.get("s3_path")run_id = dbutils.widgets.get("run_id")bronze_table = f"{catalog}.bronze.orders_raw"print("Catalog:", catalog)print("Source:", s3_path)print("Run ID:", run_id)
```

Widgets allow us to pass different input values dynamically without changing the notebook code.

### **Cell 2: Read raw data from S3**

```
raw_df = (    spark.read    .option("header", "true")    .option("inferSchema", "false")    .option("mode", "FAILFAST")    .csv(s3_path))display(raw_df)
```

### **Why are we using&#x20;**`inferSchema=false`**?**

Because Bronze should preserve raw source values as much as possible.

For example, the source contains:

```
unit_price = abc
```

If we try to enforce a numeric schema during ingestion, we risk losing the original invalid value. Instead, we will retain it as a string in Bronze and validate it in Silver.

```
raw_df.printSchema()
```

Expected schema:

```
root
 |-- order_id: string
 |-- customer_id: string
 |-- order_date: string
 |-- city: string
 |-- category: string
 |-- quantity: string
 |-- unit_price: string
 |-- status: string
```

### **Cell 3: Add audit columns**

```
bronze_df = raw_df.select(    "*",    F.col("_metadata.file_path").alias("_source_file"))bronze_df = (    bronze_df    .withColumn("_source_system", F.lit("AWS_S3"))    .withColumn("_run_id", F.lit(run_id))    .withColumn("_ingested_at", F.current_timestamp()))display(bronze_df)
```

Databricks provides the hidden `_metadata` column to capture file-level information such as the source filename and path.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **Audit columns explanation**

| Audit column      | Purpose                                 |
| ----------------- | --------------------------------------- |
| `_source_file`    | Identifies the original S3 file         |
| `_source_system`  | Identifies the source system            |
| `_run_id`         | Identifies the pipeline execution       |
| `_ingested_at`    | Records the Bronze ingestion timestamp  |
| `_validated_at`   | Records when Silver processing occurred |
| `_gold_loaded_at` | Records Gold processing time            |

### **Cell 4: Write data into Bronze Delta table**

```
(    bronze_df.write    .format("delta")    .mode("overwrite")    .saveAsTable(bronze_table))
```

### **Cell 5: Validate Bronze data**

```
bronze = spark.table(bronze_table)print("Bronze record count:", bronze.count())display(bronze)
```

Expected output:

```
Bronze record count: 14
```

The downloadable notebook additionally validates the expected CSV header, rejects empty inputs and creates the schemas automatically.

# **Phase 3: Silver layer implementation**

## **9. Notebook 02 — Data Quality and transformation**

**Notebook name:** `02_silver`

This is the most important notebook of the pipeline.

## **10. Define the Data Quality rules**

| Rule ID | Rule                                 | Error code          |
| ------- | ------------------------------------ | ------------------- |
| DQ01    | Order ID must not be empty           | MISSING_ORDER_ID    |
| DQ02    | Customer ID must not be empty        | MISSING_CUSTOMER_ID |
| DQ03    | Order date must be valid             | INVALID_ORDER_DATE  |
| DQ04    | City must not be empty               | MISSING_CITY        |
| DQ05    | Category must not be empty           | MISSING_CATEGORY    |
| DQ06    | Quantity must be a positive integer  | INVALID_QUANTITY    |
| DQ07    | Unit price must be a positive number | INVALID_UNIT_PRICE  |
| DQ08    | Status must be from an allowed list  | INVALID_STATUS      |
| DQ09    | Order ID must be unique              | DUPLICATE_ORDER_ID  |

## **11. Implement the Silver notebook**

### **Cell 1: Read data from Bronze**

```
from pyspark.sql import functions as Ffrom pyspark.sql import Windowdbutils.widgets.text("catalog", "workspace")dbutils.widgets.text("run_id", "manual-demo")catalog = dbutils.widgets.get("catalog")run_id = dbutils.widgets.get("run_id")bronze_table = f"{catalog}.bronze.orders_raw"clean_table = f"{catalog}.silver.orders_clean"reject_table = f"{catalog}.silver.orders_rejected"summary_table = f"{catalog}.silver.orders_dq_summary"bronze_df = spark.table(bronze_table)display(bronze_df)
```

### **Cell 2: Preserve original source values**

```
raw_columns = [    "order_id",    "customer_id",    "order_date",    "city",    "category",    "quantity",    "unit_price",    "status"]df = bronze_df.withColumn(    "_raw",    F.struct(*raw_columns))
```

We preserve original values so that invalid records can be investigated without losing the actual source data.

### **Cell 3: Standardize data and perform type casting**

```
df = (    df    .withColumn(        "order_id",        F.upper(F.trim("order_id"))    )    .withColumn(        "customer_id",        F.upper(F.trim("customer_id"))    )    .withColumn(        "city",        F.initcap(F.trim("city"))    )    .withColumn(        "category",        F.upper(F.trim("category"))    )    .withColumn(        "status",        F.upper(F.trim("status"))    )    .withColumn(        "order_date",        F.expr("try_cast(trim(order_date) AS DATE)")    )    .withColumn(        "quantity",        F.expr("try_cast(trim(quantity) AS INT)")
```

### **Why use TRY_CAST instead of CAST?**

A regular cast can raise an exception for malformed data under ANSI mode. `TRY_CAST` returns null for supported conversions when the input value is invalid.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



| Input          | Transformation   | Output      |
| -------------- | ---------------- | ----------- |
| `bengaluru`    | INITCAP          | Bengaluru   |
| `BENGALURU`    | INITCAP          | Bengaluru   |
| `completed`    | UPPER            | COMPLETED   |
| `Electronics`  | UPPER            | ELECTRONICS |
| `"1000"`       | TRY_CAST decimal | 1000.00     |
| `"abc"`        | TRY_CAST decimal | NULL        |
| `"2026-02-30"` | TRY_CAST date    | NULL        |

These null values will be identified by our DQ rules.

### **Cell 4: Identify duplicate records**

```
window_spec = Window.partitionBy("order_id")df = df.withColumn(    "_duplicate_count",    F.count("*").over(window_spec))display(    df.filter(F.col("_duplicate_count") > 1))
```

Expected output:

| order_id | customer_id | \_duplicate_count |
| -------- | ----------- | ----------------- |
| O1013    | C012        | 2                 |
| O1013    | C012        | 2                 |

Unlike `dropDuplicates()`, this approach allows us to identify and quarantine both duplicate records with a proper error reason.

### **Cell 5: Apply all Data Quality rules**

```
def missing(column_name):    return (        F.col(column_name).isNull()        | (F.trim(F.col(column_name)) == "")    )rules = [    (        missing("order_id"),        "MISSING_ORDER_ID"    ),    (        missing("customer_id"),        "MISSING_CUSTOMER_ID"    ),    (        F.col("order_date").isNull(),        "INVALID_ORDER_DATE"    ),    (        missing("city"),        "MISSING_CITY"    ),    (        missing("category"),        "MISSING_CATEGORY"    ),    (        F.col("quantity").isNull()        | (F.col("quantity") <= 0),        "INVALID_QUANTITY"    ),
```

Apply the rules dynamically.

```
df = df.withColumn(    "_dq_errors",    F.filter(        F.array(            *[                F.when(condition, F.lit(error))                for condition, error in rules            ]        ),        lambda x: x.isNotNull()    ))df = df.withColumn(    "_validated_at",    F.current_timestamp())display(    df.select("order_id", "_dq_errors"))
```

This approach can capture multiple DQ failures against a single record.

Expected output:

| order_id | \_dq_errors           |
| -------- | --------------------- |
| O1001    | []                    |
| O1002    | []                    |
| O1008    | [MISSING_CUSTOMER_ID] |
| O1009    | [INVALID_QUANTITY]    |
| O1010    | [INVALID_UNIT_PRICE]  |
| O1011    | [INVALID_ORDER_DATE]  |
| O1012    | [INVALID_STATUS]      |
| O1013    | [DUPLICATE_ORDER_ID]  |

An empty array means the record has passed every DQ rule.

### **Cell 6: Segregate valid and invalid records**

```
valid_df = df.filter(    F.size("_dq_errors") == 0)rejected_df = df.filter(    F.size("_dq_errors") > 0)print("Valid records:", valid_df.count())print("Rejected records:", rejected_df.count())
```

Expected output:

```
Valid records: 7
Rejected records: 7
```

### **Cell 7: Perform business transformations**

Calculate the order amount using quantity and unit price.

\\[ \text{Order Amount}=\text{Quantity}\times\text{Unit Price} \\]

```
valid_df = valid_df.withColumn(    "order_amount",    (        F.col("quantity") * F.col("unit_price")    ).cast("decimal(22,2)"))display(valid_df)
```

Expected output:

| order_id | city      | quantity | unit_price | order_amount |
| -------- | --------- | -------- | ---------- | ------------ |
| O1001    | Bengaluru | 2        | 1000       | 2000         |
| O1002    | Delhi     | 3        | 200        | 600          |
| O1003    | Bengaluru | 1        | 1500       | 1500         |
| O1004    | Mumbai    | 2        | 750        | 1500         |
| O1005    | Delhi     | 1        | 400        | 400          |
| O1006    | Mumbai    | 3        | 500        | 1500         |
| O1007    | Bengaluru | 2        | 300        | 600          |

### **Cell 8: Write clean records into Silver**

```
audit_columns = [    "_source_file",    "_source_system",    "_run_id",    "_ingested_at"]clean_df = valid_df.select(    *raw_columns,    "order_amount",    *audit_columns,    "_validated_at")(    clean_df.write    .format("delta")    .mode("overwrite")    .saveAsTable(clean_table))
```

### **Cell 9: Write rejected records into quarantine table**

```
quarantine_df = rejected_df.select(    "_raw.*",    *audit_columns,    "_dq_errors",    "_validated_at")(    quarantine_df.write    .format("delta")    .mode("overwrite")    .saveAsTable(reject_table))display(spark.table(reject_table))
```

The original value `abc` remains available in the rejected table rather than being replaced by null.

This is particularly useful when source-system teams need to investigate and correct problematic records.

### **Cell 10: Generate DQ summary and reconcile counts**

```
bronze_count = bronze_df.count()valid_count = spark.table(clean_table).count()rejected_count = spark.table(reject_table).count()assert bronze_count == valid_count + rejected_count, \    "Data reconciliation failed"dq_summary = spark.createDataFrame(    [        (            run_id,            bronze_count,            valid_count,            rejected_count        )    ],    """    _run_id STRING,    bronze_rows LONG,    valid_rows LONG,    rejected_rows LONG    """)dq_summary = (    dq_summary    .withColumn(        "dq_pass_pct",        F.round(
```

Expected output:

| bronze_rows | valid_rows | rejected_rows | dq_pass_pct |
| ----------- | ---------- | ------------- | ----------- |
| 14          | 7          | 7             | 50.00       |

The downloadable notebook additionally verifies that Bronze belongs to the current pipeline run and uses a consistent Silver validation timestamp.

# **Phase 4: Gold layer implementation**

## **12. Notebook 03 — Gold business aggregation**

**Notebook name:** `03_gold`

### **Business requirement**

The management team wants to analyze completed order sales based on city and product category.

Required metrics:

- Total completed orders.
- Total unique customers.
- Total units sold.
- Total sales revenue.

Pending and cancelled orders are valid business records, which is why they are retained in Silver. However, they must not contribute to completed sales revenue in Gold.

### **Cell 1: Read Silver data**

```
from pyspark.sql import functions as Fdbutils.widgets.text("catalog", "workspace")dbutils.widgets.text("run_id", "manual-demo")catalog = dbutils.widgets.get("catalog")run_id = dbutils.widgets.get("run_id")silver_table = f"{catalog}.silver.orders_clean"gold_table = f"{catalog}.gold.sales_summary"silver_df = spark.table(silver_table)display(silver_df)
```

### **Cell 2: Filter completed orders**

```
completed_df = silver_df.filter(    F.col("status") == "COMPLETED")display(completed_df)print("Completed orders:", completed_df.count())
```

Expected output:

```
Completed orders: 5
```

### **Cell 3: Aggregate business metrics**

```
gold_df = (    completed_df    .groupBy(        "city",        "category"    )    .agg(        F.count("*").alias("total_orders"),        F.countDistinct("customer_id")        .alias("unique_customers"),        F.sum("quantity")        .alias("total_units"),        F.sum("order_amount")        .alias("total_revenue")    )    .withColumn(        "_run_id",        F.lit(run_id)    )    .withColumn(        "_gold_loaded_at",        F.current_timestamp()    ))display(gold_df)
```

### **Cell 4: Write into Gold Delta table**

```
(    gold_df.write    .format("delta")    .mode("overwrite")    .saveAsTable(gold_table))
```

### **Cell 5: Validate Gold data**

```
display(    spark.table(gold_table)    .orderBy("city", "category"))
```

### **Expected Gold table output**

| City      | Category    | Orders | Customers | Units | Revenue |
| --------- | ----------- | ------ | --------- | ----- | ------- |
| Bengaluru | ELECTRONICS | 2      | 1         | 3     | ₹3,500  |
| Bengaluru | GROCERY     | 1      | 1         | 2     | ₹600    |
| Delhi     | GROCERY     | 1      | 1         | 3     | ₹600    |
| Mumbai    | FASHION     | 1      | 1         | 3     | ₹1,500  |

Completed sales dashboard

Total revenue

# **₹6,200**

Completed orders

# **5**

Units sold

# **11**

**Revenue by city**

Bengaluru

₹4,100

Mumbai

₹1,500

Delhi

₹600

The downloadable Gold notebook additionally validates the current run ID, reconciles the Silver record count against the DQ summary and checks that Gold revenue matches completed Silver revenue.

# **Phase 5: Create the ad hoc Databricks Workflow**

## **13. Configure Lakeflow Jobs**

Until now, we have developed individual notebooks. We will now orchestrate all three notebooks as a single pipeline.

Databricks recommends Lakeflow Jobs for notebook orchestration, task dependencies, scheduling and triggers.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **Step 1: Create a new Job**

In Databricks:

1. Go to **Jobs & Pipelines**.
2. Click **Create** → **Job**.
3. Select Notebook task.
4. Set the job name to:

```
S3_Medallion_ELT_Pipeline
```

### **Step 2: Configure Bronze task**

| Configuration | Value                              |
| ------------- | ---------------------------------- |
| Task name     | bronze_ingest                      |
| Type          | Notebook                           |
| Notebook      | 01_bronze                          |
| Compute       | Serverless or supported UC compute |
| Depends on    | None                               |

Save the task.

### **Step 3: Configure Silver task**

Click **Add task**.

| Configuration | Value         |
| ------------- | ------------- |
| Task name     | silver_dq     |
| Type          | Notebook      |
| Notebook      | 02_silver     |
| Depends on    | bronze_ingest |
| Run if        | All succeeded |

The Silver task will execute only after Bronze completes successfully.

### **Step 4: Configure Gold task**

| Configuration | Value          |
| ------------- | -------------- |
| Task name     | gold_aggregate |
| Type          | Notebook       |
| Notebook      | 03_gold        |
| Depends on    | silver_dq      |
| Run if        | All succeeded  |

### **Final Workflow DAG**

Databricks uses task dependencies to determine the order of execution and whether downstream tasks should run after an upstream task fails.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **14. Configure dynamic Job parameters**

Open the job configuration and find the **Parameters** section.

Add the following three job-level parameters.

| Parameter key | Default value                           |
| ------------- | --------------------------------------- |
| catalog       | workspace                               |
| s3_path       | s3://your-s3-bucket/elt-demo/orders.csv |
| run_id        | `{{job.run_id}}`                        |

The `run_id` is a Databricks dynamic value reference that resolves to the actual job execution ID.

For example:

```
run_id = 583926194823
```

All three notebooks will receive the same run ID automatically.

Job-level parameters are automatically passed down to notebook tasks that accept key-value parameters.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **Why use job parameters?**

Tomorrow, if you receive a different CSV file, you do not need to modify the notebook code.

For example:

```
s3://your-s3-bucket/elt-demo/orders_batch_02.csv
```

You can simply override the `s3_path` parameter when triggering the job.

## **15. Configure ad hoc execution**

Under Job settings:

| Configuration           | Value               |
| ----------------------- | ------------------- |
| Schedule                | None                |
| Trigger                 | None                |
| Maximum concurrent runs | 1                   |
| Execution               | Manual              |
| Queueing                | Enable if available |

We are limiting concurrent execution because two simultaneous runs could overwrite each other's snapshots.

Do not configure a periodic or file-arrival trigger.

Whenever you want to execute the pipeline, click:

**Jobs & Pipelines → S3_Medallion_ELT_Pipeline → Run now**

You can also use **Run now with different parameters** (or different settings) to provide another S3 path.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **Expected successful execution**

**S3_Medallion_ELT_Pipeline**

Illustrative successful job run

Succeeded

**bronze_ingest**

14 records ingested from S3

Success

**silver_dq**

7 accepted, 7 quarantined

Success

**gold_aggregate**

4 aggregated business records

Success

# **Phase 6: End-to-end pipeline validation**

## **16. Validate using Databricks SQL**

Open the SQL Editor or the provided `04_validate` notebook.

### **Query 1: Check Bronze records**

```
SELECT *
FROM workspace.bronze.orders_raw;
```

### **Query 2: Check Silver clean records**

```
SELECT *
FROM workspace.silver.orders_clean;
```

### **Query 3: Check invalid records and rejection reasons**

```
SELECT
    order_id,
    customer_id,
    quantity,
    unit_price,
    order_date,
    _dq_errors,
    _run_id
FROM workspace.silver.orders_rejected;
```

### **Query 4: Generate DQ failure report**

```
SELECT
    error_reason,
    COUNT(*) AS failed_records
FROM (
    SELECT EXPLODE(_dq_errors) AS error_reason
    FROM workspace.silver.orders_rejected
)
GROUP BY error_reason
ORDER BY failed_records DESC;
```

**Data quality failure report**

Duplicate order ID

2

Missing customer ID

1

Invalid quantity

1

Invalid unit price

1

Invalid order date

1

Invalid status

1

### **Query 5: Check DQ summary**

```
SELECT *
FROM workspace.silver.orders_dq_summary;
```

### **Query 6: Check Gold sales**

```
SELECT *
FROM workspace.gold.sales_summary
ORDER BY total_revenue DESC;
```

### **Query 7: Generate business KPI report**

```
SELECT
    SUM(total_orders) AS completed_orders,
    SUM(total_units) AS units_sold,
    SUM(total_revenue) AS total_revenue
FROM workspace.gold.sales_summary;
```

Expected result:

| completed_orders | units_sold | total_revenue |
| ---------------- | ---------- | ------------- |
| 5                | 11         | 6200.00       |

### **Query 8: Check Delta transaction history**

```
DESCRIBE HISTORY workspace.bronze.orders_raw;
```

```
DESCRIBE HISTORY workspace.silver.orders_clean;
```

```
DESCRIBE HISTORY workspace.gold.sales_summary;
```

Run the job multiple times and observe how new Delta table versions are generated.

# **Phase 7: Failure handling and testing**

## **17. Hands-on testing scenarios**

Perform these scenarios to understand how the pipeline behaves under different conditions.

| Test scenario                       | Expected behavior                                           |
| ----------------------------------- | ----------------------------------------------------------- |
| Execute with original CSV           | Pipeline succeeds                                           |
| Execute the same CSV again          | No duplicate accumulation                                   |
| Add a valid new order to CSV        | Order appears in Bronze and Silver                          |
| Add a negative quantity             | Record goes to quarantine                                   |
| Add an invalid price                | Record goes to quarantine                                   |
| Add an invalid order date           | Record goes to quarantine                                   |
| Change S3 path to nonexistent file  | Bronze fails; Silver and Gold are skipped                   |
| Supply an empty source              | Bronze fails before overwriting existing data               |
| All source records fail business DQ | Records are quarantined; Silver clean and Gold become empty |
| Upstream task fails                 | Dependent tasks are skipped                                 |

## **18. Practical lab: Correct rejected records and reprocess**

Suppose the source-system team corrects the following record:

Before:

```
O1009,C008,2026-12-04,Mumbai,fashion,-2,500,completed
```

After:

```
O1009,C008,2026-12-04,Mumbai,fashion,2,500,completed
```

Upload the complete corrected CSV snapshot to S3, then execute the job again.

**Before correction**

Valid records

# **7**

Rejected records

# **7**

Gold revenue

# **₹6,200**

**After correction**

Valid records

# **8**

Rejected records

# **6**

Gold revenue

# **₹7,200**

This demonstrates how a data engineer can identify bad data, coordinate with the source-system team, correct the source and reprocess the pipeline.

## **19. Optional: Fail the pipeline based on DQ threshold**

Currently, the pipeline quarantines invalid records and continues processing valid records.

In an enterprise environment, sometimes the business requires the entire pipeline to fail when too many records are invalid.

Add the following code at the end of the Silver notebook, after saving the DQ results.

```
failure_threshold = 20.0failure_percentage = (    rejected_count / bronze_count) * 100if failure_percentage > failure_threshold:    raise RuntimeError(        f"DQ threshold exceeded. "        f"Failure percentage: {failure_percentage}%"    )print("Data Quality threshold passed")
```

With the original dataset:

```
Allowed failure threshold: 20%
Actual failure percentage: 50%

RuntimeError: DQ threshold exceeded.
Failure percentage: 50.0%
```

In this case, the Gold task will not execute.

This threshold is intentionally not enabled in the downloadable notebooks so that the original demonstration can complete successfully.

# **20. How to make this pipeline production-ready**

The current lab demonstrates the complete ELT lifecycle. In a production environment, we would introduce the following additional components.

| Requirement                   | Production implementation                                     |
| ----------------------------- | ------------------------------------------------------------- |
| Incremental ingestion         | COPY INTO or Auto Loader                                      |
| Insert and update records     | Delta MERGE INTO                                              |
| Duplicate file prevention     | File ingestion control table                                  |
| Dynamic source configurations | Metadata-driven framework                                     |
| Configurable DQ rules         | DQ rules configuration table                                  |
| Pipeline execution history    | Append-only audit table                                       |
| Error notification            | Lakeflow Job notifications                                    |
| Failed-record reprocessing    | Dedicated quarantine reprocessing job                         |
| Data lineage                  | Unity Catalog                                                 |
| Data optimization             | Liquid clustering and predictive optimization where supported |
| Security                      | Unity Catalog privileges and service principals               |
| Environment management        | DEV, QA and PROD catalogs                                     |
| Deployment                    | Databricks Declarative Automation Bundles                     |

### **Important implementation decisions and limitations**

The provided pipeline uses dedicated managed Delta tables and a full-refresh strategy. It does not accumulate historical batches. The DQ summary also represents the latest processed snapshot rather than a permanent execution history.

Each Delta table write is transactional individually, but the entire multi-table workflow is not one atomic transaction. If an intermediate task fails, different layers may temporarily represent different runs. Production consumers should check the successful publication status before consuming the refreshed data.

I have verified the Python notebook syntax, sample dataset, expected DQ results and Gold revenue calculations locally. I have not executed the notebooks inside your actual Databricks workspace, so the remaining environment-specific requirements are your catalog permissions, compute availability and existing S3 connectivity.

## **21. Final pipeline summary**

S3 data ingestion

Audit column generation

Medallion architecture

9 data quality rules

Rejected-record handling

Business transformations

Data reconciliation

Ad hoc orchestration

Parameterized notebooks

Repeatable snapshot loads

**Download the complete ready-to-execute Databricks ELT project⁠**
