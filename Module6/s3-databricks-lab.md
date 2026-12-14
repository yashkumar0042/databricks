# End-to-end ELT pipeline using AWS S3

> Full lab from the original ELT response, using the complete importable notebook source. All code blocks retain their indentation. Visuals are included in the companion ZIP; extract it alongside this Markdown file to display them.

Bronze • Silver • Gold | PySpark • Delta Lake • Unity Catalog • Lakeflow Jobs

Build an ad hoc Order Sales pipeline that extracts CSV data from an existing S3 connection, loads raw data with audit columns, validates and transforms it in Silver, and publishes business-ready sales metrics in Gold.

![Figure 01](elt_md_assets/figure_01.png)

*Figure 1. S3-to-Gold architecture, including the quarantine path.*

Lab outcome: 14 raw records, 7 clean records, 7 rejected records, 4 Gold groups and ₹6,200 completed-order revenue.

## 1. Solution overview

| Component | Technology |
| --- | --- |
| Source system | AWS S3 |
| Source file format | CSV |
| Processing engine | Apache Spark / PySpark |
| Storage format | Delta Lake |
| Data architecture | Medallion Architecture |
| Governance | Unity Catalog |
| Data quality | PySpark validation rules |
| Orchestration | Databricks Lakeflow Jobs (Workflows) |
| Execution mode | Ad hoc / on demand |
| Loading strategy | Full snapshot refresh |

### Why this is ELT

| Stage | Operation |
| --- | --- |
| Extract | Read CSV data from AWS S3 |
| Load | Load raw data into Bronze Delta table |
| Transform | Perform DQ checks, cleansing and transformations in Silver |
| Serve | Aggregate business-ready data into Gold |

Unlike ETL, the main business transformations happen after the data is loaded into Databricks. The lab uses a full-refresh snapshot: rerunning the same complete file replaces the target snapshots instead of appending duplicates. For incremental historical loads use a different strategy such as MERGE INTO or COPY INTO.

### 2. Project files

| File | Purpose |
| --- | --- |
| orders.csv | Sample CSV with valid and deliberately invalid records |
| 01_bronze.py | Bronze ingestion notebook |
| 02_silver.py | Silver DQ and transformation notebook |
| 03_gold.py | Gold aggregation notebook |
| 04_validate.sql | SQL validation notebook |
| README.md | Setup instructions and loading policy |
| databricks_elt_lab.zip | All six files in the original project archive |

All notebook source is reproduced as editable, copyable code in this guide. The notebook cells below follow the original downloadable source, with its extra validation and reconciliation guards. The cells have been subdivided for teaching; execute them in the order shown.

## 3. Source dataset and DQ issues

Save the following exact content as orders.csv (UTF-8). The data intentionally contains invalid values and duplicate order IDs.

```csv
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

| Order ID | Data quality issue |
| --- | --- |
| O1008 | Customer ID is missing |
| O1009 | Quantity is negative |
| O1010 | Price contains a non-numeric value |
| O1011 | Invalid calendar date |
| O1012 | Invalid order status |
| O1013 | Duplicate order ID (first occurrence) |
| O1013 | Duplicate order ID (second occurrence) |

Both occurrences of the duplicate order are rejected because no reliable business rule is available to select one.

![Figure 02](elt_md_assets/figure_02.png)

*Figure 2. Expected sample DQ distribution.*

## Phase 1 — Environment setup

### 4. Upload CSV to AWS S3

Open AWS Console → S3 → your existing bucket. Create elt-demo and upload orders.csv. The AWS S3 connection is already configured, so IAM and storage-credential setup are not repeated.

![Figure 03](elt_md_assets/figure_03.png)

*Figure 3. S3 object folder layout.*

```text
s3://your-s3-bucket/elt-demo/orders.csv
```

Copy the actual URI. It will be passed dynamically as a pipeline parameter.

### 5. Verify S3 connectivity

Create a temporary Python notebook and run:

```python
s3_path = "s3://your-s3-bucket/elt-demo/orders.csv"

df = (
    spark.read
    .option("header", "true")
    .csv(s3_path)
)

display(df)
```

Expected output: all 14 rows. If PERMISSION_DENIED occurs, verify READ FILES permission on the Unity Catalog external location covering this S3 path for the execution identity.

### 6. Create Bronze, Silver and Gold schemas

```sql
SHOW CATALOGS;

CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.silver;
CREATE SCHEMA IF NOT EXISTS workspace.gold;
```

Use your actual writable catalog instead of workspace if required. These commands are also performed by the Bronze notebook. You need the appropriate catalog, schema and table permissions.

## 7. Import notebooks and prepare compute

![Figure 04](elt_md_assets/figure_04.png)

*Figure 4. Catalog, schemas and five managed Delta tables.*

All five tables are automatically created when the pipeline runs.

### Import steps

1. Extract the original project ZIP or create notebooks manually from this guide.
2. Open Workspace in Databricks.
3. Create a folder named S3_ELT_Pipeline.
4. Select Import and import the three Python source notebooks and the optional SQL validation notebook.
5. Attach Unity Catalog-enabled compute (serverless where supported).

The downloadable Python files include the Databricks notebook source header and COMMAND separators, enabling notebook import.

### Execution prerequisites

| Prerequisite | What to verify |
| --- | --- |
| Source access | Existing external location and READ FILES permission |
| Catalog access | Writable catalog and appropriate schema/table privileges |
| Compute | Unity Catalog-compatible compute |
| Input | Complete CSV snapshot; source remains unchanged during execution |
| Safety | Use dedicated demo tables; overwrites replace existing snapshots |

### Notebook execution order

![Figure 05](elt_md_assets/figure_05.png)

*Figure 5. Notebook sequence and success-based dependencies.*

## Phase 2 — Bronze layer implementation

### 8. Notebook 01 — Bronze ingestion

Notebook: 01_bronze. Read S3 CSV; retain original source values; validate the header and nonempty input; generate audit columns; store in a managed Bronze Delta table.

#### Cell 1 — Import libraries and define parameters

```python
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("s3_path", "s3://YOUR-BUCKET/elt-demo/orders.csv")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
s3_path = dbutils.widgets.get("s3_path").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert s3_path.startswith("s3://") and "YOUR-BUCKET" not in s3_path, "Set a real S3 path"
assert run_id, "run_id is required"
for layer in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{layer}`")
bronze_table = f"{catalog}.bronze.orders_raw"
```

Widgets allow the same code to receive different input values. The catalog guard permits simple catalog names, the S3 guard requires an actual path, and the run_id is required. The schema loop creates the three layers automatically.

#### Cell 2 — Read raw CSV and validate the header

```python
expected = ["order_id", "customer_id", "order_date", "city", "category", "quantity", "unit_price", "status"]
raw = (spark.read.option("header", "true")
       .option("inferSchema", "false")
       .option("mode", "FAILFAST")
       .csv(s3_path))
assert raw.columns == expected, f"Unexpected CSV header: {raw.columns}"
assert raw.limit(1).count() > 0, "Empty source; refusing to overwrite Bronze"
```

inferSchema=false keeps business fields as strings. For example, unit_price=abc is preserved in Bronze rather than prematurely converted to null. FAILFAST is used for structural parsing failures; business-rule failures are handled in Silver.

#### Inspect source (optional teaching cell)

```python
display(raw)
raw.printSchema()
```

## 8. Bronze ingestion — audit and write

#### Expected raw schema

```text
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

#### Cell 3 — Add technical audit columns

```python
bronze = raw.select("*", F.col("_metadata.file_path").alias("_source_file"))
bronze = (bronze.withColumn("_source_system", F.lit("AWS_S3"))
          .withColumn("_run_id", F.lit(run_id))
          .withColumn("_ingested_at", F.current_timestamp()))
```

The Databricks hidden _metadata column provides source file information, including the path.

```python
display(bronze)
```

| Audit column | Purpose |
| --- | --- |
| _source_file | Original S3 file path |
| _source_system | Source system: AWS_S3 |
| _run_id | Pipeline execution identifier |
| _ingested_at | Bronze ingestion timestamp |
| _validated_at | Silver validation timestamp |
| _gold_loaded_at | Gold processing timestamp |

#### Cells 4–5 — Write and validate Bronze Delta table

```python
# Full snapshot overwrite: use dedicated demo tables only.
bronze.write.format("delta").mode("overwrite").saveAsTable(bronze_table)
saved = spark.table(bronze_table)
print(f"Bronze rows: {saved.count()}, run_id: {run_id}")
display(saved)
```

Expected: Bronze rows: 14, run_id: manual-demo (or your actual job ID).

## Phase 3 — Silver layer implementation

### 9. Notebook 02 — DQ and transformation

Read Bronze; preserve raw values; normalize data; safely convert types; detect duplicates; separate valid and invalid records; write clean data, quarantine and DQ metrics.

![Figure 06](elt_md_assets/figure_06.png)

*Figure 6. Valid and rejected record routing.*

### 10. Data quality rules

| Rule | Condition | Error code |
| --- | --- | --- |
| DQ01 | Order ID must not be empty | MISSING_ORDER_ID |
| DQ02 | Customer ID must not be empty | MISSING_CUSTOMER_ID |
| DQ03 | Order date must be valid | INVALID_ORDER_DATE |
| DQ04 | City must not be empty | MISSING_CITY |
| DQ05 | Category must not be empty | MISSING_CATEGORY |
| DQ06 | Quantity must be a positive integer | INVALID_QUANTITY |
| DQ07 | Unit price must be a positive number | INVALID_UNIT_PRICE |
| DQ08 | Status must be allowed | INVALID_STATUS |
| DQ09 | Order ID must be unique | DUPLICATE_ORDER_ID |

The allowed status values are COMPLETED, PENDING and CANCELLED. Multiple failing rules can be recorded against the same row.

## 11. Silver notebook — read and standardize

#### Cell 1 — Read data from Bronze

```python
import re
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert run_id, "run_id is required"
bronze_table = f"{catalog}.bronze.orders_raw"
clean_table = f"{catalog}.silver.orders_clean"
reject_table = f"{catalog}.silver.orders_rejected"
summary_table = f"{catalog}.silver.orders_dq_summary"
raw_cols = ["order_id", "customer_id", "order_date", "city", "category", "quantity", "unit_price", "status"]
audit_cols = ["_source_file", "_source_system", "_run_id", "_ingested_at"]
bronze = spark.table(bronze_table)
bronze_count = bronze.count()
assert bronze_count > 0 and bronze.filter(~F.col("_run_id").eqNullSafe(F.lit(run_id))).count() == 0, "Bronze snapshot does not match this run"
validated_at = datetime.now(timezone.utc)
```

The run ID guard prevents a stale Bronze snapshot being processed as a new execution. A single validation timestamp is shared by the Silver outputs.

```python
display(bronze)
```

#### Cell 2 — Preserve original values

```python
# Keep the unmodified business values for the rejected-record table.
work = bronze.withColumn("_raw", F.struct(*raw_cols))
```

The _raw struct preserves original business fields, including bad inputs, for the rejected-record table.

#### Cell 3 — Standardize data and perform type casting

```python
work = (work.withColumn("order_id", F.upper(F.trim("order_id")))
        .withColumn("customer_id", F.upper(F.trim("customer_id")))
        .withColumn("city", F.initcap(F.trim("city")))
        .withColumn("category", F.upper(F.trim("category")))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("order_date", F.expr("try_cast(trim(order_date) AS DATE)"))
        .withColumn("quantity", F.expr("try_cast(trim(quantity) AS INT)"))
        .withColumn("unit_price", F.expr("try_cast(trim(unit_price) AS DECIMAL(12,2))")))
```

TRY_CAST returns null for supported conversions when the value is malformed, instead of raising the usual ANSI casting error.

```python
display(work)
```

## 11. Silver notebook — duplicates and rules

| Input | Transformation | Output |
| --- | --- | --- |
| bengaluru | INITCAP | Bengaluru |
| BENGALURU | INITCAP | Bengaluru |
| completed | UPPER | COMPLETED |
| Electronics | UPPER | ELECTRONICS |
| "1000" | TRY_CAST decimal | 1000.00 |
| "abc" | TRY_CAST decimal | NULL |
| "2026-02-30" | TRY_CAST date | NULL |

#### Cell 4 — Identify duplicates

```python
work = work.withColumn("_duplicate_count", F.count("*").over(Window.partitionBy("order_id")))

def missing(name):
    return F.col(name).isNull() | (F.trim(F.col(name)) == "")
```

```python
display(work.filter(F.col("_duplicate_count") > 1))
```

| order_id | customer_id | _duplicate_count |
| --- | --- | --- |
| O1013 | C012 | 2 |
| O1013 | C012 | 2 |

Unlike dropDuplicates(), this approach quarantines both duplicates with a reason.

#### Cell 5 — Apply all DQ rules

```python
rules = [
    (missing("order_id"), "MISSING_ORDER_ID"),
    (missing("customer_id"), "MISSING_CUSTOMER_ID"),
    (F.col("order_date").isNull(), "INVALID_ORDER_DATE"),
    (missing("city"), "MISSING_CITY"),
    (missing("category"), "MISSING_CATEGORY"),
    (F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY"),
    (F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "INVALID_UNIT_PRICE"),
    (missing("status") | ~F.col("status").isin("COMPLETED", "PENDING", "CANCELLED"), "INVALID_STATUS"),
    (~missing("order_id") & (F.col("_duplicate_count") > 1), "DUPLICATE_ORDER_ID"),
]
```

```python
checked = (work.withColumn("_dq_errors", F.filter(F.array(*[F.when(test, F.lit(reason)) for test, reason in rules]), lambda x: x.isNotNull()))
           .withColumn("_validated_at", F.lit(validated_at)))
```

```python
display(checked.select("order_id", "_dq_errors"))
```

The rules generate an array of non-null error codes. Empty array = passed all DQ rules.

## 11. Silver notebook — segregate and enrich

#### Expected DQ output

| order_id | _dq_errors |
| --- | --- |
| O1001 | [] |
| O1002 | [] |
| O1008 | [MISSING_CUSTOMER_ID] |
| O1009 | [INVALID_QUANTITY] |
| O1010 | [INVALID_UNIT_PRICE] |
| O1011 | [INVALID_ORDER_DATE] |
| O1012 | [INVALID_STATUS] |
| O1013 | [DUPLICATE_ORDER_ID] (both occurrences) |

#### Cells 6–7 — Segregate valid/invalid rows and transform

```python
valid = (checked.filter(F.size("_dq_errors") == 0)
         .withColumn("order_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(22,2)"))
         .select(*raw_cols, "order_amount", *audit_cols, "_validated_at"))
rejected = (checked.filter(F.size("_dq_errors") > 0)
            .select("_raw.*", *audit_cols, "_dq_errors", "_validated_at"))
```

Business transformation: Order Amount = Quantity × Unit Price. The decimal(22,2) cast keeps a fixed monetary precision.

```python
print("Valid records:", valid.count())
print("Rejected records:", rejected.count())
display(valid)
```

Expected: 7 valid records, 7 rejected records.

| order_id | city | quantity | unit_price | order_amount |
| --- | --- | --- | --- | --- |
| O1001 | Bengaluru | 2 | 1000 | 2000 |
| O1002 | Delhi | 3 | 200 | 600 |
| O1003 | Bengaluru | 1 | 1500 | 1500 |
| O1004 | Mumbai | 2 | 750 | 1500 |
| O1005 | Delhi | 1 | 400 | 400 |
| O1006 | Mumbai | 3 | 500 | 1500 |
| O1007 | Bengaluru | 2 | 300 | 600 |

The clean projection retains normalized business values and the audit columns. The rejected projection retains original business values, audit columns and DQ reasons.

## 11. Silver notebook — write and reconcile

#### Cells 8–9 — Save clean and rejected tables

```python
valid.write.format("delta").mode("overwrite").saveAsTable(clean_table)
rejected.write.format("delta").mode("overwrite").saveAsTable(reject_table)
```

The original price abc remains in quarantine for investigation, instead of being replaced by null. The clean table contains only records that passed every rule.

#### Cell 10 — Generate DQ summary and reconcile counts

```python
valid_count = spark.table(clean_table).count()
rejected_count = spark.table(reject_table).count()
assert bronze_count == valid_count + rejected_count, "DQ reconciliation failed"
summary = (spark.createDataFrame([(run_id, bronze_count, valid_count, rejected_count)],
            "_run_id string, bronze_rows long, valid_rows long, rejected_rows long")
           .withColumn("dq_pass_pct", F.round(F.col("valid_rows") * 100.0 / F.col("bronze_rows"), 2))
           .withColumn("_validated_at", F.lit(validated_at)))
summary.write.format("delta").mode("overwrite").saveAsTable(summary_table)
print(f"Bronze={bronze_count}, valid={valid_count}, rejected={rejected_count}")
display(spark.table(summary_table))
display(spark.table(reject_table))
display(spark.table(clean_table))
```

The reconciliation equation is Bronze rows = valid rows + rejected rows. If it fails, the Silver task raises an error and Gold does not run.

| bronze_rows | valid_rows | rejected_rows | dq_pass_pct |
| --- | --- | --- | --- |
| 14 | 7 | 7 | 50.00 |

The summary table also contains _run_id and _validated_at. The original notebook displays all three outputs: DQ summary, quarantine and clean table.

## Phase 4 — Gold layer implementation

### 12. Notebook 03 — Business aggregation

Management wants completed-order sales by city and product category: total completed orders, unique customers, units sold and revenue. PENDING and CANCELLED are valid Silver records, but must not contribute to completed sales revenue.

#### Cell 1 — Read Silver and validate current run

```python
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert run_id, "run_id is required"
clean_table = f"{catalog}.silver.orders_clean"
summary_table = f"{catalog}.silver.orders_dq_summary"
gold_table = f"{catalog}.gold.sales_summary"
summary = spark.table(summary_table).collect()
assert len(summary) == 1 and summary[0]["_run_id"] == run_id, "DQ summary does not match this run"
silver = spark.table(clean_table)
assert silver.count() == summary[0]["valid_rows"], "Silver count does not match DQ summary"
assert silver.filter(~F.col("_run_id").eqNullSafe(F.lit(run_id))).count() == 0, "Silver snapshot does not match this run"
```

```python
display(silver)
```

The Gold task checks that the DQ summary belongs to this run, that its valid row count matches Silver, and that all clean records have the matching run ID.

#### Cell 2 — Filter completed orders

```python
completed = silver.filter(F.col("status") == "COMPLETED")
```

```python
display(completed)
print("Completed orders:", completed.count())
```

Expected: 5 completed orders.

#### Cell 3 — Aggregate business metrics

```python
gold = (completed.groupBy("city", "category")
        .agg(F.count("*").alias("total_orders"),
             F.countDistinct("customer_id").alias("unique_customers"),
             F.sum("quantity").alias("total_units"),
             F.sum("order_amount").alias("total_revenue"))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_gold_loaded_at", F.current_timestamp()))
```

```python
display(gold)
```

## 12. Gold — write, validate and report

#### Cells 4–5 — Write into Gold Delta table and reconcile

```python
gold.write.format("delta").mode("overwrite").saveAsTable(gold_table)
saved = spark.table(gold_table)
expected = completed.agg(F.count("*").alias("orders"), F.sum("order_amount").alias("revenue")).first()
actual = saved.agg(F.sum("total_orders").alias("orders"), F.sum("total_revenue").alias("revenue")).first()
assert (actual["orders"] or 0) == expected["orders"], "Gold order reconciliation failed"
assert (actual["revenue"] or 0) == (expected["revenue"] or 0), "Gold revenue reconciliation failed"
print(f"Gold groups: {saved.count()}, completed orders: {expected['orders']}, revenue: {expected['revenue'] or 0}")
display(saved.orderBy("city", "category"))
```

The final checks reconcile both completed order count and revenue against the Silver table.

| City | Category | Orders | Customers | Units | Revenue |
| --- | --- | --- | --- | --- | --- |
| Bengaluru | ELECTRONICS | 2 | 1 | 3 | ₹3,500 |
| Bengaluru | GROCERY | 1 | 1 | 2 | ₹600 |
| Delhi | GROCERY | 1 | 1 | 3 | ₹600 |
| Mumbai | FASHION | 1 | 1 | 3 | ₹1,500 |

![Figure 07](elt_md_assets/figure_07.png)

*Figure 7. Expected completed sales dashboard and city-level revenue.*

Total completed orders: 5. Total units: 11. Total completed-order revenue: ₹6,200. Unique customers is a per-city/category measure and should not be summed across groups as an overall distinct-customer count.

## Phase 5 — Create the ad hoc Workflow

### 13. Configure Lakeflow Jobs

Orchestrate the three notebooks as one pipeline. Open Jobs & Pipelines → Create → Job. Choose a Notebook task. Set the job name to S3_Medallion_ELT_Pipeline.

| Configuration | Bronze task | Silver task | Gold task |
| --- | --- | --- | --- |
| Task name | bronze_ingest | silver_dq | gold_aggregate |
| Type | Notebook | Notebook | Notebook |
| Notebook | 01_bronze | 02_silver | 03_gold |
| Compute | Serverless / UC compute | Serverless / UC compute | Serverless / UC compute |
| Depends on | None | bronze_ingest | silver_dq |
| Run if | — | All succeeded | All succeeded |

Save Bronze, click Add task for Silver, select its dependency and save. Repeat for Gold. Dependencies determine execution order and prevent downstream processing after failure.

![Figure 08](elt_md_assets/figure_08.png)

*Figure 8. Final Workflow DAG.*

### 14. Configure dynamic job parameters

| Parameter key | Default value |
| --- | --- |
| catalog | workspace |
| s3_path | s3://your-s3-bucket/elt-demo/orders.csv |
| run_id | {{job.run_id}} |

The run_id dynamic reference resolves to the actual job execution ID (e.g. 583926194823). Job parameters propagate to notebook widgets; all three notebooks receive the same run ID. Use the actual S3 path, not the placeholder. To process a different complete snapshot, override s3_path, e.g. s3://your-s3-bucket/elt-demo/orders_batch_02.csv.

## 15. Configure ad hoc execution

| Configuration | Value |
| --- | --- |
| Schedule | None |
| Trigger | None |
| Maximum concurrent runs | 1 |
| Execution | Manual |
| Queueing | Enable if available |

Limit concurrent runs because simultaneous executions could overwrite each other’s snapshots. Do not configure a periodic or file-arrival trigger.

### Run the pipeline

Jobs & Pipelines → S3_Medallion_ELT_Pipeline → Run now. Use Run now with different parameters/settings to provide another S3 path. Alternatively, run notebooks manually in order using identical catalog and run_id values.

![Figure 09](elt_md_assets/figure_09.png)

*Figure 9. Illustrative successful execution (expected, not a workspace screenshot).*

### Execution checklist

- Bronze: 14 records ingested from S3.
- Silver: 7 accepted and 7 quarantined; 50% DQ pass.
- Gold: 4 aggregate groups; 5 completed orders; 11 units; ₹6,200 revenue.

Open each task’s output to inspect its logs and displayed DataFrames. If an upstream task fails, its downstream tasks are skipped under the All succeeded dependency condition.

## Phase 6 — End-to-end validation

### 16. Validate using Databricks SQL

Open the SQL Editor or 04_validate notebook. Change workspace to your chosen catalog if needed.

#### Query 1 — Bronze records

```sql
SELECT *
FROM workspace.bronze.orders_raw;
```

#### Query 2 — Silver clean records

```sql
SELECT *
FROM workspace.silver.orders_clean;
```

#### Query 3 — Invalid rows and rejection reasons

```sql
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

#### Query 4 — DQ failure report

```sql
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

![Figure 10](elt_md_assets/figure_10.png)

*Figure 10. Counts of failed rules (a row may have multiple errors).*

## 16. SQL validation — metrics and history

#### Query 5 — DQ summary

```sql
SELECT *
FROM workspace.silver.orders_dq_summary;
```

#### Query 6 — Gold sales

```sql
SELECT *
FROM workspace.gold.sales_summary
ORDER BY total_revenue DESC;
```

#### Query 7 — Business KPI report

```sql
SELECT
    SUM(total_orders) AS completed_orders,
    SUM(total_units) AS units_sold,
    SUM(total_revenue) AS total_revenue
FROM workspace.gold.sales_summary;
```

| completed_orders | units_sold | total_revenue |
| --- | --- | --- |
| 5 | 11 | 6200.00 |

#### Query 8 — Delta transaction history

```sql
DESCRIBE HISTORY workspace.bronze.orders_raw;

DESCRIBE HISTORY workspace.silver.orders_clean;

DESCRIBE HISTORY workspace.gold.sales_summary;
```

Run the job multiple times and observe new Delta versions.

#### Additional queries from the imported 04_validate.sql notebook

```sql
SELECT order_id, explode(_dq_errors) AS reason
FROM workspace.silver.orders_rejected ORDER BY order_id;

SELECT city, category, total_orders, unique_customers,
       total_units, total_revenue
FROM workspace.gold.sales_summary ORDER BY city, category;
```

## Phase 7 — Failure handling and testing

### 17. Hands-on testing scenarios

| Test scenario | Expected behavior |
| --- | --- |
| Original CSV | Pipeline succeeds |
| Execute same CSV again | No duplicate accumulation |
| Add a valid order | Appears in Bronze and Silver |
| Negative quantity | Quarantine |
| Invalid price | Quarantine |
| Invalid order date | Quarantine |
| Nonexistent S3 path | Bronze fails; downstream skipped |
| Empty source | Bronze fails before overwriting existing data |
| All records fail business DQ | Quarantine contains all records; Silver and Gold empty |
| Upstream task fails | Dependent tasks skipped |

### 18. Correct rejected records and reprocess

Source-system team corrects O1009. Before:

```csv
O1009,C008,2026-12-04,Mumbai,fashion,-2,500,completed
```

After:

```csv
O1009,C008,2026-12-04,Mumbai,fashion,2,500,completed
```

Upload the complete corrected CSV snapshot, not only the corrected row. Run the job again.

![Figure 11](elt_md_assets/figure_11.png)

*Figure 11. DQ and revenue before and after correcting O1009.*

This demonstrates detection, source-team coordination, correction and reprocessing.

## 19. Optional DQ failure threshold

The default pipeline quarantines invalid data and continues with valid records. Some businesses require a job failure when the rejected percentage exceeds a limit. Add the following after the Silver summary is written.

```python
failure_threshold = 20.0

failure_percentage = (
    rejected_count / bronze_count
) * 100

if failure_percentage > failure_threshold:
    raise RuntimeError(
        f"DQ threshold exceeded. "
        f"Failure percentage: {failure_percentage}%"
    )

print("Data Quality threshold passed")
```

#### Expected result for original CSV

```text
Allowed failure threshold: 20%
Actual failure percentage: 50%

RuntimeError: DQ threshold exceeded.
Failure percentage: 50.0%
```

The Gold task does not execute because the Silver task fails. The DQ summary and rejected rows remain available. This threshold is not enabled by default so the initial demonstration succeeds.

### 20. Production-ready extensions

| Requirement | Production implementation |
| --- | --- |
| Incremental ingestion | COPY INTO or Auto Loader |
| Insert and update records | Delta MERGE INTO |
| Duplicate file prevention | File ingestion control table |
| Dynamic source configurations | Metadata-driven framework |
| Configurable DQ rules | DQ rules configuration table |
| Execution history | Append-only audit table |
| Error notification | Lakeflow Job notifications |
| Rejected-record reprocessing | Dedicated quarantine reprocessing job |
| Data lineage | Unity Catalog |
| Optimization | Liquid clustering and predictive optimization where supported |
| Security | Unity Catalog privileges and service principals |
| Environment management | DEV, QA and PROD catalogs |
| Deployment | Databricks Declarative Automation Bundles |

## 21. Final pipeline summary

![Figure 12](elt_md_assets/figure_12.png)

*Figure 12. End-to-end record reconciliation and business results.*

### Implementation decisions and limitations

The pipeline uses dedicated managed Delta tables and full-refresh overwrite. It does not accumulate historical batches. The DQ summary is the latest snapshot, not a permanent history. Each table write is individually transactional; the multi-table workflow is not one atomic transaction. A failed intermediate task may leave mixed-run layers; consumers should check successful publication status before using the refreshed data. Keep the source file immutable while the job runs.

The Python source syntax, sample records, expected DQ outcomes and Gold revenue were verified locally in the original lab. No execution in your actual Databricks workspace was performed; catalog permissions, compute availability and existing S3 connectivity are environment-specific.

### What you have implemented

S3 ingestion • Audit column generation • Medallion architecture • Nine DQ rules • Rejected-record handling • Business transformations • Data reconciliation • Ad hoc orchestration • Parameterized notebooks • Repeatable snapshot loads.

### Documentation references

Databricks AWS documentation: https://docs.databricks.com/aws/en/ — Unity Catalog external locations and permissions, file metadata column, try_cast, Lakeflow Jobs task dependencies, job parameters and dynamic value references.

All diagrams and dashboard visuals in this guide are recreated from the original response; they represent the expected lab results, not actual Databricks UI screenshots.

## Appendix A — Complete original notebook source

The source below is reproduced verbatim, including Databricks notebook headers and cell separators. The teaching cells above include optional display statements. Use either approach, not both in the same run. Replace the S3 and catalog placeholders before execution.

### `01_bronze.py`

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: extract S3 CSV and load raw Delta snapshot

# COMMAND ----------
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("s3_path", "s3://YOUR-BUCKET/elt-demo/orders.csv")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
s3_path = dbutils.widgets.get("s3_path").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert s3_path.startswith("s3://") and "YOUR-BUCKET" not in s3_path, "Set a real S3 path"
assert run_id, "run_id is required"
for layer in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{layer}`")
bronze_table = f"{catalog}.bronze.orders_raw"

# COMMAND ----------
expected = ["order_id", "customer_id", "order_date", "city", "category", "quantity", "unit_price", "status"]
raw = (spark.read.option("header", "true")
       .option("inferSchema", "false")
       .option("mode", "FAILFAST")
       .csv(s3_path))
assert raw.columns == expected, f"Unexpected CSV header: {raw.columns}"
assert raw.limit(1).count() > 0, "Empty source; refusing to overwrite Bronze"
bronze = raw.select("*", F.col("_metadata.file_path").alias("_source_file"))
bronze = (bronze.withColumn("_source_system", F.lit("AWS_S3"))
          .withColumn("_run_id", F.lit(run_id))
          .withColumn("_ingested_at", F.current_timestamp()))

# COMMAND ----------
# Full snapshot overwrite: use dedicated demo tables only.
bronze.write.format("delta").mode("overwrite").saveAsTable(bronze_table)
saved = spark.table(bronze_table)
print(f"Bronze rows: {saved.count()}, run_id: {run_id}")
display(saved)
```

### `02_silver.py`

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: validate, quarantine, standardize and enrich

# COMMAND ----------
import re
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert run_id, "run_id is required"
bronze_table = f"{catalog}.bronze.orders_raw"
clean_table = f"{catalog}.silver.orders_clean"
reject_table = f"{catalog}.silver.orders_rejected"
summary_table = f"{catalog}.silver.orders_dq_summary"
raw_cols = ["order_id", "customer_id", "order_date", "city", "category", "quantity", "unit_price", "status"]
audit_cols = ["_source_file", "_source_system", "_run_id", "_ingested_at"]
bronze = spark.table(bronze_table)
bronze_count = bronze.count()
assert bronze_count > 0 and bronze.filter(~F.col("_run_id").eqNullSafe(F.lit(run_id))).count() == 0, "Bronze snapshot does not match this run"
validated_at = datetime.now(timezone.utc)

# COMMAND ----------
# Keep the unmodified business values for the rejected-record table.
work = bronze.withColumn("_raw", F.struct(*raw_cols))
work = (work.withColumn("order_id", F.upper(F.trim("order_id")))
        .withColumn("customer_id", F.upper(F.trim("customer_id")))
        .withColumn("city", F.initcap(F.trim("city")))
        .withColumn("category", F.upper(F.trim("category")))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("order_date", F.expr("try_cast(trim(order_date) AS DATE)"))
        .withColumn("quantity", F.expr("try_cast(trim(quantity) AS INT)"))
        .withColumn("unit_price", F.expr("try_cast(trim(unit_price) AS DECIMAL(12,2))")))
work = work.withColumn("_duplicate_count", F.count("*").over(Window.partitionBy("order_id")))

def missing(name):
    return F.col(name).isNull() | (F.trim(F.col(name)) == "")

# COMMAND ----------
rules = [
    (missing("order_id"), "MISSING_ORDER_ID"),
    (missing("customer_id"), "MISSING_CUSTOMER_ID"),
    (F.col("order_date").isNull(), "INVALID_ORDER_DATE"),
    (missing("city"), "MISSING_CITY"),
    (missing("category"), "MISSING_CATEGORY"),
    (F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY"),
    (F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "INVALID_UNIT_PRICE"),
    (missing("status") | ~F.col("status").isin("COMPLETED", "PENDING", "CANCELLED"), "INVALID_STATUS"),
    (~missing("order_id") & (F.col("_duplicate_count") > 1), "DUPLICATE_ORDER_ID"),
]
checked = (work.withColumn("_dq_errors", F.filter(F.array(*[F.when(test, F.lit(reason)) for test, reason in rules]), lambda x: x.isNotNull()))
           .withColumn("_validated_at", F.lit(validated_at)))
valid = (checked.filter(F.size("_dq_errors") == 0)
         .withColumn("order_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(22,2)"))
         .select(*raw_cols, "order_amount", *audit_cols, "_validated_at"))
rejected = (checked.filter(F.size("_dq_errors") > 0)
            .select("_raw.*", *audit_cols, "_dq_errors", "_validated_at"))

# COMMAND ----------
valid.write.format("delta").mode("overwrite").saveAsTable(clean_table)
rejected.write.format("delta").mode("overwrite").saveAsTable(reject_table)
valid_count = spark.table(clean_table).count()
rejected_count = spark.table(reject_table).count()
assert bronze_count == valid_count + rejected_count, "DQ reconciliation failed"
summary = (spark.createDataFrame([(run_id, bronze_count, valid_count, rejected_count)],
            "_run_id string, bronze_rows long, valid_rows long, rejected_rows long")
           .withColumn("dq_pass_pct", F.round(F.col("valid_rows") * 100.0 / F.col("bronze_rows"), 2))
           .withColumn("_validated_at", F.lit(validated_at)))
summary.write.format("delta").mode("overwrite").saveAsTable(summary_table)
print(f"Bronze={bronze_count}, valid={valid_count}, rejected={rejected_count}")
display(spark.table(summary_table))
display(spark.table(reject_table))
display(spark.table(clean_table))
```

### `03_gold.py`

```python
# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: completed-order sales summary by city and category

# COMMAND ----------
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "manual-demo")
catalog = dbutils.widgets.get("catalog").strip()
run_id = dbutils.widgets.get("run_id").strip()
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog), "Use a simple catalog name"
assert run_id, "run_id is required"
clean_table = f"{catalog}.silver.orders_clean"
summary_table = f"{catalog}.silver.orders_dq_summary"
gold_table = f"{catalog}.gold.sales_summary"
summary = spark.table(summary_table).collect()
assert len(summary) == 1 and summary[0]["_run_id"] == run_id, "DQ summary does not match this run"
silver = spark.table(clean_table)
assert silver.count() == summary[0]["valid_rows"], "Silver count does not match DQ summary"
assert silver.filter(~F.col("_run_id").eqNullSafe(F.lit(run_id))).count() == 0, "Silver snapshot does not match this run"

# COMMAND ----------
completed = silver.filter(F.col("status") == "COMPLETED")
gold = (completed.groupBy("city", "category")
        .agg(F.count("*").alias("total_orders"),
             F.countDistinct("customer_id").alias("unique_customers"),
             F.sum("quantity").alias("total_units"),
             F.sum("order_amount").alias("total_revenue"))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_gold_loaded_at", F.current_timestamp()))

# COMMAND ----------
gold.write.format("delta").mode("overwrite").saveAsTable(gold_table)
saved = spark.table(gold_table)
expected = completed.agg(F.count("*").alias("orders"), F.sum("order_amount").alias("revenue")).first()
actual = saved.agg(F.sum("total_orders").alias("orders"), F.sum("total_revenue").alias("revenue")).first()
assert (actual["orders"] or 0) == expected["orders"], "Gold order reconciliation failed"
assert (actual["revenue"] or 0) == (expected["revenue"] or 0), "Gold revenue reconciliation failed"
print(f"Gold groups: {saved.count()}, completed orders: {expected['orders']}, revenue: {expected['revenue'] or 0}")
display(saved.orderBy("city", "category"))
```

### `04_validate.sql`

```sql
-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Validate the demo. Change workspace to your catalog if needed.

-- COMMAND ----------
SELECT * FROM workspace.silver.orders_dq_summary;

-- COMMAND ----------
SELECT order_id, explode(_dq_errors) AS reason FROM workspace.silver.orders_rejected ORDER BY order_id;

-- COMMAND ----------
SELECT city, category, total_orders, unique_customers, total_units, total_revenue FROM workspace.gold.sales_summary ORDER BY city, category;

-- COMMAND ----------
SELECT sum(total_orders) AS completed_orders, sum(total_units) AS total_units, sum(total_revenue) AS total_revenue FROM workspace.gold.sales_summary;

-- COMMAND ----------
DESCRIBE HISTORY workspace.bronze.orders_raw;
```

## Appendix B — Original project README

# S3 → Bronze → Silver → Gold (Databricks)

1. Upload orders.csv to your configured S3 path (e.g. s3://your-bucket/elt-demo/orders.csv).
2. Use a writable Unity Catalog catalog (workspace is the example); grant the job identity READ FILES on the external location and catalog/schema/table permissions. Use a dedicated lab catalog; these notebooks overwrite the named tables.
3. Import 01_bronze.py, 02_silver.py, 03_gold.py, and optionally 04_validate.sql as source notebooks into a workspace folder.
4. Create a Lakeflow Job with three Notebook tasks: bronze_ingest → silver_dq → gold_aggregate. Use supported Unity Catalog compute; no schedule or trigger. Set maximum concurrent runs to 1.
5. Set job parameters catalog=workspace (or your catalog), s3_path=s3://your-bucket/elt-demo/orders.csv, run_id={{job.run_id}}. Job parameters propagate to notebook widgets. Click Run now. Alternatively, run the notebooks manually in order, using matching catalog and run_id values and the actual s3_path in Bronze.
6. Run 04_validate.sql (change workspace if required). Expect 14 Bronze rows, 7 accepted, 7 rejected, 50% DQ pass, 5 completed orders, 11 units, 6200.00 total revenue, 4 Gold groups.

Policy: this is a full snapshot refresh, not incremental ingestion. Both copies of a duplicate order are quarantined. Structural CSV parsing failures may stop the run; business-rule failures are quarantined. Pending and cancelled orders are valid Silver records but excluded from completed revenue. No cross-table atomicity: inspect job success before consuming new snapshots; a failed run can leave mixed layer versions. The DQ summary is a current-run snapshot, not a historical audit ledger. Source files should be immutable while the job runs. A new file replaces the previous dataset. No Databricks workspace execution was performed here.
