# Handling Late-Arriving Data in Databricks

Late-arriving data is one of the most common challenges in real-time and batch data engineering pipelines. It occurs when data arrives at the processing system after its expected processing time or after the corresponding business date has already been processed.

In Databricks, we can handle late-arriving data using **Delta Lake MERGE, Auto Loader, Structured Streaming, Watermarking, Deduplication and incremental aggregation.**

We will implement an end-to-end, industry-oriented lab using PySpark, Delta Lake and Databricks Unity Catalog Volumes, without requiring an external AWS S3 connection.

---

## 1. Understanding late-arriving data

Consider an e-commerce company that receives daily sales transactions from multiple stores.

| Order ID | Order date | Arrival date | Amount | Status       |
| -------- | ---------- | ------------ | ------ | ------------ |
| 101      | 25 Dec     | 25 Dec       | ₹1,000 | On time      |
| 102      | 25 Dec     | 25 Dec       | ₹2,000 | On time      |
| 103      | 25 Dec     | 26 Dec       | ₹1,500 | Late arrival |
| 104      | 25 Dec     | 28 Dec       | ₹3,000 | Late arrival |
| 105      | 26 Dec     | 26 Dec       | ₹2,500 | On time      |

On 25 December, the pipeline generates a sales report showing ₹3,000.

However, two additional transactions belonging to 25 December arrive on subsequent days.

### Impact of late-arriving transactions

Sales belonging to 25 December increase as delayed transactions arrive.

The pipeline must automatically correct the historical sales report without creating duplicate transactions or reprocessing the entire historical dataset.

---

## 2. Why does late-arriving data occur?

| Reason                 | Real-world scenario                            |
| ---------------------- | ---------------------------------------------- |
| Network failure        | Retail store loses internet connectivity       |
| Source system downtime | ERP system is unavailable                      |
| Delayed file delivery  | Vendor sends yesterday's CSV today             |
| Manual uploads         | Business team uploads files after the deadline |
| API failure            | Third-party API responds late                  |
| Retry mechanism        | Failed transactions are resent                 |
| Partial file delivery  | Source sends missing records separately        |
| CDC delay              | Database changes reach the destination late    |
| Data correction        | Previously received transactions are corrected |

## 3. Different approaches to handling late-arriving data

| Approach                | Suitable for                              |
| ----------------------- | ----------------------------------------- |
| Delta Lake MERGE        | Batch processing, corrections and upserts |
| Auto Loader             | Incremental ingestion of delayed files    |
| Watermarking            | Stateful streaming aggregations           |
| Lookback window         | Reprocessing recent historical periods    |
| Change Data Feed        | Propagating historical changes downstream |
| SCD Type 2              | Late-arriving dimension changes           |
| Quarantine and replay   | Extremely late or invalid records         |
| Incremental aggregation | Correcting historical reports             |

**Recommended industrial approach:** Auto Loader + Bronze Delta table + Silver MERGE + incremental Gold aggregation.

---

# 4. End-to-end lab: Late-arriving sales data

## Architecture

### Lab objectives

- Process normal daily CSV files.
- Automatically discover late-arriving files.
- Identify late records using event time and ingestion time.
- Handle partial and overlapping files.
- Prevent duplicate transactions.
- Prevent older records from overwriting newer records.
- Correct historical Gold-layer aggregations.
- Make the pipeline safe to rerun.

### Prerequisites

Use a Databricks Python notebook with serverless compute or compatible Databricks compute, Unity Catalog access and permission to create schemas, volumes and tables.

This lab uses simulated historical dates and a managed Volume. No external cloud storage connection is required.

---

## Step 1: Create the schema and Volume

**Databricks Cell 1 — Python**

```python
CATALOG = "workspace"
SCHEMA = "late_arrival_lab"

DB = f"{CATALOG}.{SCHEMA}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS {DB}.sales_volume
""")

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/sales_volume"

LANDING_PATH = f"{BASE_PATH}/landing"
CHECKPOINT_PATH = f"{BASE_PATH}/checkpoints/bronze"
SCHEMA_PATH = f"{BASE_PATH}/schemas/bronze"

dbutils.fs.mkdirs(LANDING_PATH)

print("Database:", DB)
print("Landing path:", LANDING_PATH)
```

If your workspace does not contain a catalog named `workspace`, execute:

```python
display(spark.sql("SHOW CATALOGS"))
```

Replace `workspace` with an existing writable Unity Catalog catalog.

---

## Step 2: Create the initial sales file

Assume that the pipeline receives three transactions on 25 December 2026.

**Databricks Cell 2 — Python**

```python
day1_data = """order_id,customer,city,order_date,amount,updated_at
101,Rahul,Delhi,2026-12-25,1000,2026-12-25 09:00:00
102,Amit,Mumbai,2026-12-25,2000,2026-12-25 10:00:00
103,Priya,Bangalore,2026-12-25,1500,2026-12-25 11:00:00
"""

dbutils.fs.put(
    f"{LANDING_PATH}/sales_20261225_120000.csv",
    day1_data,
    True
)

display(dbutils.fs.ls(LANDING_PATH))
```

### Expected source data

| order_id | customer | city      | order_date | amount |
| -------- | -------- | --------- | ---------- | ------ |
| 101      | Rahul    | Delhi     | 2026-12-25 | 1000   |
| 102      | Amit     | Mumbai    | 2026-12-25 | 2000   |
| 103      | Priya    | Bangalore | 2026-12-25 | 1500   |

Total sales: **₹4,500**

---

## Step 3: Define the source schema

**Databricks Cell 3 — Python**

```python
from pyspark.sql import functions as F
from pyspark.sql.types import *

sales_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer", StringType(), True),
    StructField("city", StringType(), True),
    StructField("order_date", DateType(), True),
    StructField("amount", DecimalType(12, 2), True),
    StructField("updated_at", TimestampType(), True)
])

spark.conf.set("spark.sql.session.timeZone", "UTC")
```

### Important timestamp fields

| Column                | Purpose                                      |
| --------------------- | -------------------------------------------- |
| `order_date`          | Actual business or event date                |
| `updated_at`          | When the source record was last modified     |
| `ingestion_timestamp` | When Databricks received the record          |
| `arrival_date`        | Date on which the pipeline received the data |
| `source_file`         | File from which the record originated        |
| `delay_days`          | Difference between arrival and business date |

The `updated_at` field is particularly important because a file arriving later does not necessarily contain the latest version of a transaction.

---

## Step 4: Implement Bronze ingestion using Auto Loader

Auto Loader incrementally discovers new files and maintains processing progress through checkpoints.

For this lab, we will derive a simulated arrival date from the filename so that historical processing can be demonstrated without waiting for multiple days.

**Databricks Cell 4 — Python**

```python
def ingest_bronze():

    bronze_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("header", "true")
        .schema(sales_schema)
        .load(LANDING_PATH)
        .withColumn(
            "source_file",
            F.col("_metadata.file_name")
        )
        .withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "arrival_date",
            F.to_date(
                F.regexp_extract(
                    F.col("source_file"),
                    r"sales_(\d{8})_",
                    1
                ),
                "yyyyMMdd"
            )
        )
        .withColumn(
            "delay_days",
            F.datediff(
                F.col("arrival_date"),
                F.col("order_date")
            )
        )
        .withColumn(
            "is_late_arrival",
            F.col("delay_days") > 0
        )
    )

    query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(availableNow=True)
        .toTable(f"{DB}.bronze_sales")
    )

    query.awaitTermination()

    print("Bronze ingestion completed")
```

**Databricks Cell 5 — Python**

```python
ingest_bronze()

display(
    spark.table(f"{DB}.bronze_sales")
    .select(
        "order_id",
        "order_date",
        "amount",
        "arrival_date",
        "delay_days",
        "is_late_arrival"
    )
)
```

### Expected output

| order_id | order_date | amount | arrival_date | delay_days | is_late_arrival |
| -------- | ---------- | ------ | ------------ | ---------- | --------------- |
| 101      | 2026-12-25 | 1000   | 2026-12-25   | 0          | false           |
| 102      | 2026-12-25 | 2000   | 2026-12-25   | 0          | false           |
| 103      | 2026-12-25 | 1500   | 2026-12-25   | 0          | false           |

### How Auto Loader handles files

Auto Loader handles file-level incremental ingestion. However, if the same transaction arrives in two different files, Auto Loader does not automatically perform business-level deduplication.

That is the responsibility of the Silver layer.

---

## Step 5: Create the Silver Delta table

**Databricks Cell 6 — Python**

```python
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.silver_sales (
    order_id INT,
    customer STRING,
    city STRING,
    order_date DATE,
    amount DECIMAL(12,2),
    updated_at TIMESTAMP,
    arrival_date DATE,
    ingestion_timestamp TIMESTAMP,
    source_file STRING,
    delay_days INT,
    is_late_arrival BOOLEAN
)
USING DELTA
""")
```

## Step 6: Implement deduplication and MERGE

We need to handle three scenarios.

| Scenario                                          | Action |
| ------------------------------------------------- | ------ |
| New order arrives late                            | INSERT |
| Existing order arrives with newer version         | UPDATE |
| Existing order arrives with older or same version | IGNORE |

```svg
<svg viewBox="0 0 340 280" width="100%" xmlns="http://www.w3.org/2000/svg"><rect x="100" y="5" width="140" height="34" rx="6" fill="#64748b" fill-opacity=".12" stroke="#64748b" /><text x="170" y="26" text-anchor="middle" font-size="11" fill="currentColor">Incoming transaction</text><path d="M170 39 V55" stroke="currentColor" fill="none" /><path d="M170 55 L270 100 L170 145 L70 100 Z" stroke="#64748b" fill="#64748b" fill-opacity=".1" /><text x="170" y="97" text-anchor="middle" font-size="11" fill="currentColor">Order ID already</text><text x="170" y="111" text-anchor="middle" font-size="11" fill="currentColor">exists?</text><path d="M70 100 H38 V160 M170 145 V160" stroke="currentColor" fill="none" /><text x="42" y="90" font-size="10" fill="currentColor">No</text><text x="178" y="154" font-size="10" fill="currentColor">Yes</text><rect x="4" y="160" width="70" height="36" rx="6" fill="#16a34a" fill-opacity=".14" stroke="#16a34a" /><text x="39" y="182" font-size="11" font-weight="600" fill="currentColor" text-anchor="middle">INSERT</text><path d="M200 160 L295 195 L200 230 L105 195 Z" stroke="#64748b" fill="#64748b" fill-opacity=".1" /><text x="200" y="192" font-size="10" text-anchor="middle" fill="currentColor">Newer updated_at?</text><path d="M105 195 H90 V245 M295 195 H310 V245" fill="none" stroke="currentColor" /><text x="78" y="224" font-size="10" fill="currentColor">Yes</text><text x="316" y="224" font-size="10" fill="currentColor">No</text><rect x="48" y="245" width="84" height="30" rx="5" fill="#2563eb" fill-opacity=".12" stroke="#2563eb" /><rect x="260" y="245" width="76" height="30" rx="5" fill="#64748b" fill-opacity=".12" stroke="#64748b" /><text x="90" y="264" font-size="11" font-weight="600" text-anchor="middle" fill="currentColor">UPDATE</text><text x="298" y="264" font-size="11" font-weight="600" text-anchor="middle" fill="currentColor">IGNORE</text></svg>
```

**Databricks Cell 7 — Python**

```python
from pyspark.sql.window import Window
from delta.tables import DeltaTable

def process_silver():

    bronze_df = spark.table(f"{DB}.bronze_sales")

    valid_df = bronze_df.filter(
        F.col("order_id").isNotNull() &
        F.col("order_date").isNotNull() &
        F.col("updated_at").isNotNull() &
        F.col("amount").isNotNull() &
        (F.col("amount") >= 0)
    )

    window_spec = (
        Window.partitionBy("order_id")
        .orderBy(
            F.col("updated_at").desc(),
            F.col("ingestion_timestamp").desc(),
            F.col("source_file").desc()
        )
    )

    latest_records = (
        valid_df
        .withColumn(
            "row_number",
            F.row_number().over(window_spec)
        )
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    silver_table = DeltaTable.forName(
        spark,
        f"{DB}.silver_sales"
    )

    (
        silver_table.alias("target")
        .merge(
            latest_records.alias("source"),
            "target.order_id = source.order_id"
        )
        .whenMatchedUpdateAll(
            condition="""
                source.updated_at > target.updated_at
            """
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Silver processing completed")
```

**Databricks Cell 8 — Python**

```python
process_silver()

display(
    spark.table(f"{DB}.silver_sales")
    .orderBy("order_id")
)
```

### Why use `updated_at` instead of ingestion time?

Consider the following scenario.

| Order ID | Amount | Source updated_at | Arrival date |
| -------- | ------ | ----------------- | ------------ |
| 101      | 1200   | 26 Dec, 10 AM     | 26 Dec       |
| 101      | 1000   | 25 Dec, 9 AM      | 28 Dec       |

The second record arrives later but contains outdated information.

Without a version check, the pipeline might incorrectly overwrite ₹1,200 with ₹1,000.

The following condition prevents this:

```sql
source.updated_at > target.updated_at
```

---

## Step 7: Create the Gold table

**Databricks Cell 9 — Python**

```python
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.gold_daily_sales (
    order_date DATE,
    total_orders BIGINT,
    total_sales DECIMAL(22,2),
    last_refreshed_at TIMESTAMP
)
USING DELTA
""")
```

## Step 8: Implement Gold aggregation

For the initial lab, we will recalculate all daily aggregations from the Silver table. Later, we will optimize this to process only affected business dates.

**Databricks Cell 10 — Python**

```python
def process_gold():

    daily_sales = (
        spark.table(f"{DB}.silver_sales")
        .groupBy("order_date")
        .agg(
            F.count("*").alias("total_orders"),
            F.sum("amount").alias("total_sales")
        )
        .withColumn(
            "last_refreshed_at",
            F.current_timestamp()
        )
    )

    gold_table = DeltaTable.forName(
        spark,
        f"{DB}.gold_daily_sales"
    )

    (
        gold_table.alias("target")
        .merge(
            daily_sales.alias("source"),
            "target.order_date = source.order_date"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )

    print("Gold processing completed")
```

**Databricks Cell 11 — Python**

```python
process_gold()

display(
    spark.table(f"{DB}.gold_daily_sales")
    .orderBy("order_date")
)
```

### Expected Day 1 output

| order_date | total_orders | total_sales |
| ---------- | ------------ | ----------- |
| 2026-12-25 | 3            | 4500.00     |

---

# 5. Simulate late-arriving data

Now assume that on 26 December, the source system sends another CSV file containing:

- A late transaction belonging to 25 December.
- A normal transaction belonging to 26 December.
- A duplicate transaction.
- A correction to an existing transaction.

## Step 9: Create the Day 2 file

**Databricks Cell 12 — Python**

```python
day2_data = """order_id,customer,city,order_date,amount,updated_at
104,Neha,Delhi,2026-12-25,3000,2026-12-25 14:00:00
105,Rohit,Pune,2026-12-26,2500,2026-12-26 09:00:00
102,Amit,Mumbai,2026-12-25,2000,2026-12-25 10:00:00
101,Rahul,Delhi,2026-12-25,1200,2026-12-26 10:00:00
"""

dbutils.fs.put(
    f"{LANDING_PATH}/sales_20261226_120000.csv",
    day2_data,
    True
)
```

### Incoming records

| Order ID | Amount | Scenario                           |
| -------- | ------ | ---------------------------------- |
| 104      | 3000   | Late-arriving transaction          |
| 105      | 2500   | Normal transaction                 |
| 102      | 2000   | Duplicate transaction              |
| 101      | 1200   | Correction to existing transaction |

## Step 10: Execute the pipeline again

**Databricks Cell 13 — Python**

```python
ingest_bronze()
process_silver()
process_gold()
```

## Step 11: Verify the Bronze table

**Databricks Cell 14 — Python**

```python
display(
    spark.table(f"{DB}.bronze_sales")
    .select(
        "order_id",
        "amount",
        "order_date",
        "arrival_date",
        "delay_days",
        "is_late_arrival"
    )
    .orderBy("arrival_date", "order_id")
)
```

### Expected output

| Order ID | Amount | Order date | Arrival date | Late  |
| -------- | ------ | ---------- | ------------ | ----- |
| 101      | 1000   | 25 Dec     | 25 Dec       | false |
| 102      | 2000   | 25 Dec     | 25 Dec       | false |
| 103      | 1500   | 25 Dec     | 25 Dec       | false |
| 101      | 1200   | 25 Dec     | 26 Dec       | true  |
| 102      | 2000   | 25 Dec     | 26 Dec       | true  |
| 104      | 3000   | 25 Dec     | 26 Dec       | true  |
| 105      | 2500   | 26 Dec     | 26 Dec       | false |

Bronze contains all seven records because it preserves raw source history.

## Step 12: Verify the Silver table

**Databricks Cell 15 — Python**

```python
display(
    spark.table(f"{DB}.silver_sales")
    .select(
        "order_id",
        "customer",
        "order_date",
        "amount"
    )
    .orderBy("order_id")
)
```

### Expected output

| Order ID | Customer | Order date | Amount |
| -------- | -------- | ---------- | ------ |
| 101      | Rahul    | 25 Dec     | 1200   |
| 102      | Amit     | 25 Dec     | 2000   |
| 103      | Priya    | 25 Dec     | 1500   |
| 104      | Neha     | 25 Dec     | 3000   |
| 105      | Rohit    | 26 Dec     | 2500   |

Notice that order 102 is not duplicated and order 101 has been updated.

## Step 13: Verify the Gold table

**Databricks Cell 16 — Python**

```python
display(
    spark.table(f"{DB}.gold_daily_sales")
    .orderBy("order_date")
)
```

### Expected output

| order_date | total_orders | total_sales |
| ---------- | ------------ | ----------- |
| 2026-12-25 | 4            | 7700.00     |
| 2026-12-26 | 1            | 2500.00     |

25 December sales report

Before late arrival

# ₹4,500

3 orders

After late arrival

# ₹7,700

4 orders · +71.1% revenue

Original

**₹4,500**

Corrected

**₹7,700**

The historical report has automatically been corrected.

---

# 6. Handle extremely late and outdated data

Assume that on 28 December, another file arrives containing a transaction from 25 December and an outdated version of order 101.

**Databricks Cell 17 — Python**

```python
day3_data = """order_id,customer,city,order_date,amount,updated_at
106,Karan,Delhi,2026-12-25,500,2026-12-25 15:00:00
101,Rahul,Delhi,2026-12-25,1000,2026-12-25 09:00:00
107,Simran,Pune,2026-12-28,4000,2026-12-28 08:00:00
"""

dbutils.fs.put(
    f"{LANDING_PATH}/sales_20261228_120000.csv",
    day3_data,
    True
)

ingest_bronze()
process_silver()
process_gold()
```

**Databricks Cell 18 — Python**

```python
display(
    spark.table(f"{DB}.gold_daily_sales")
    .orderBy("order_date")
)
```

### Expected output

| order_date | total_orders | total_sales |
| ---------- | ------------ | ----------- |
| 2026-12-25 | 5            | 8200.00     |
| 2026-12-26 | 1            | 2500.00     |
| 2026-12-28 | 1            | 4000.00     |

Order 101 still has an amount of ₹1,200 because the outdated version was ignored.

---

# 7. Test pipeline idempotency

Idempotency means executing the same pipeline multiple times should not create duplicate business records or incorrectly increase sales.

**Databricks Cell 19 — Python**

```python
ingest_bronze()
process_silver()
process_gold()

bronze_count = spark.table(
    f"{DB}.bronze_sales"
).count()

silver_count = spark.table(
    f"{DB}.silver_sales"
).count()

gold_count = spark.table(
    f"{DB}.gold_daily_sales"
).count()

print("Bronze records:", bronze_count)
print("Silver records:", silver_count)
print("Gold records:", gold_count)

assert bronze_count == 10
assert silver_count == 7
assert gold_count == 3

print("Idempotency test passed")
```

### Expected output

```text
Bronze records: 10
Silver records: 7
Gold records: 3
Idempotency test passed
```

**Databricks Cell 20 — Python**

```python
order_101 = (
    spark.table(f"{DB}.silver_sales")
    .filter(F.col("order_id") == 101)
    .first()
)

assert order_101["amount"] == 1200

total_sales = (
    spark.table(f"{DB}.silver_sales")
    .agg(F.sum("amount"))
    .first()[0]
)

assert total_sales == 14700

print("Outdated record protection passed")
print("Total sales:", total_sales)
```

### Expected output

```text
Outdated record protection passed
Total sales: 14700.00
```

---

# 8. Production optimization using Delta Change Data Feed

The previous implementation is suitable for learning, but it scans the entire Bronze and Silver tables on every execution.

Suppose the Silver table contains 500 million transactions covering five years. Recalculating all historical sales whenever one late transaction arrives would be expensive.

Instead, use **Delta Change Data Feed (CDF)** to identify affected business dates and recalculate only those dates.

## Step 1: Enable Change Data Feed

**Databricks Cell 21 — Python**

```python
spark.sql(f"""
ALTER TABLE {DB}.silver_sales
SET TBLPROPERTIES (
    delta.enableChangeDataFeed = true
)
""")
```

CDF captures changes occurring after it is enabled.

## Step 2: Capture the current Silver table version

**Databricks Cell 22 — Python**

```python
def get_latest_version(table_name):

    return (
        DeltaTable.forName(spark, table_name)
        .history(1)
        .select("version")
        .first()[0]
    )

previous_version = get_latest_version(
    f"{DB}.silver_sales"
)

print("Previous version:", previous_version)
```

## Step 3: Simulate another late-arriving file

**Databricks Cell 23 — Python**

```python
day4_data = """order_id,customer,city,order_date,amount,updated_at
108,Anjali,Delhi,2026-12-25,800,2026-12-25 18:00:00
"""

dbutils.fs.put(
    f"{LANDING_PATH}/sales_20261229_120000.csv",
    day4_data,
    True
)

ingest_bronze()
process_silver()

current_version = get_latest_version(
    f"{DB}.silver_sales"
)

print("Current version:", current_version)
```

## Step 4: Identify affected dates

**Databricks Cell 24 — Python**

```python
if current_version > previous_version:

    changes_df = (
        spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option(
            "startingVersion",
            previous_version + 1
        )
        .option(
            "endingVersion",
            current_version
        )
        .table(f"{DB}.silver_sales")
    )

    affected_dates = (
        changes_df
        .select("order_date")
        .distinct()
    )

else:

    affected_dates = (
        spark.table(f"{DB}.silver_sales")
        .select("order_date")
        .limit(0)
    )

display(affected_dates)
```

### Expected output

| order_date |
| ---------- |
| 2026-12-25 |

CDF includes update preimages and postimages. Including both ensures that if a transaction's business date changes, both the old and new dates can be recalculated.

## Step 5: Recalculate only affected dates

**Databricks Cell 25 — Python**

```python
silver_snapshot = (
    spark.read
    .option("versionAsOf", current_version)
    .table(f"{DB}.silver_sales")
)

recalculated_sales = (
    silver_snapshot
    .join(
        affected_dates,
        on="order_date",
        how="inner"
    )
    .groupBy("order_date")
    .agg(
        F.count("*").alias("total_orders"),
        F.sum("amount").alias("total_sales")
    )
)

incremental_gold = (
    affected_dates
    .join(
        recalculated_sales,
        on="order_date",
        how="left"
    )
    .withColumn(
        "total_orders",
        F.coalesce(
            F.col("total_orders"),
            F.lit(0)
        )
    )
    .withColumn(
        "total_sales",
        F.coalesce(
            F.col("total_sales"),
            F.lit(0).cast("decimal(22,2)")
        )
    )
    .withColumn(
        "last_refreshed_at",
        F.current_timestamp()
    )
)

gold_table = DeltaTable.forName(
    spark,
    f"{DB}.gold_daily_sales"
)

(
    gold_table.alias("target")
    .merge(
        incremental_gold.alias("source"),
        "target.order_date = source.order_date"
    )
    .whenMatchedDelete(
        condition="source.total_orders = 0"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll(
        condition="source.total_orders > 0"
    )
    .execute()
)

display(
    spark.table(f"{DB}.gold_daily_sales")
    .orderBy("order_date")
)
```

### Expected output

| order_date | total_orders | total_sales |
| ---------- | ------------ | ----------- |
| 2026-12-25 | 6            | 9000.00     |
| 2026-12-26 | 1            | 2500.00     |
| 2026-12-28 | 1            | 4000.00     |

Only the 25 December aggregation is recalculated.

In production, persist the last successfully processed CDF version in a control table. Advance it only after the Gold MERGE succeeds. This allows failed processing to resume safely.

---

# 9. Handling late-arriving data using Watermarking

Watermarking is another important technique, primarily used in stateful Structured Streaming operations.

Without watermarking, Spark might need to retain historical aggregation state indefinitely because another event could arrive at any time.

A watermark allows Spark to clean up old state and limit memory consumption.

## Example: Two-hour watermark

### Interactive watermark demonstration

Assume the maximum observed event time is 12:00 PM.

Allowed lateness

- 1 hour
- 2 hours
- 3 hours\
  Current selection unavailable.

Incoming event delay

**minutes**

> **Slider**
>
> Current value unavailable.
>
> **Range:** 0 to 240
>
> **Step:** 15

---

Watermark time

## :00 AM

Incoming event

Events beyond the threshold may be dropped by stateful operations. Actual behavior depends on the operator, window and watermark progression.

## Ready-to-execute streaming lab

This is a separate lab demonstrating event-time window aggregation.

### Cell 1: Create streaming directories

```python
STREAM_PATH = f"{BASE_PATH}/stream_events"
STREAM_CP = f"{BASE_PATH}/checkpoints/watermark"

dbutils.fs.mkdirs(STREAM_PATH)
```

### Cell 2: Create initial events

```python
events = """event_id,event_time,amount
1,2026-12-25 09:10:00,100
2,2026-12-25 09:20:00,200
3,2026-12-25 10:10:00,300
4,2026-12-25 12:00:00,400
"""

dbutils.fs.put(
    f"{STREAM_PATH}/events_001.csv",
    events,
    True
)
```

### Cell 3: Define streaming aggregation

```python
event_schema = """
    event_id INT,
    event_time TIMESTAMP,
    amount INT
"""

def run_watermark_stream():

    events_df = (
        spark.readStream
        .format("csv")
        .option("header", "true")
        .schema(event_schema)
        .load(STREAM_PATH)
    )

    aggregated_df = (
        events_df
        .withWatermark("event_time", "2 hours")
        .groupBy(
            F.window("event_time", "1 hour")
        )
        .agg(
            F.count("*").alias("total_events"),
            F.sum("amount").alias("total_amount")
        )
    )

    query = (
        aggregated_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", STREAM_CP)
        .trigger(availableNow=True)
        .toTable(f"{DB}.stream_hourly_sales")
    )

    query.awaitTermination()

run_watermark_stream()
```

### Cell 4: Send delayed events

```python
late_events = """event_id,event_time,amount
5,2026-12-25 09:30:00,500
6,2026-12-25 11:30:00,600
7,2026-12-25 15:00:00,700
"""

dbutils.fs.put(
    f"{STREAM_PATH}/events_002.csv",
    late_events,
    True
)

run_watermark_stream()
```

### Cell 5: Check results

```python
display(
    spark.table(f"{DB}.stream_hourly_sales")
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "total_events",
        "total_amount"
    )
    .orderBy("window_start")
)
```

### Expected behaviour

| Event time | Amount | Behaviour                                              |
| ---------- | ------ | ------------------------------------------------------ |
| 09:30      | 500    | Can be dropped because its window is already finalized |
| 11:30      | 600    | Within the previous watermark threshold                |
| 15:00      | 700    | Advances maximum observed event time                   |

In append mode, aggregation results are emitted only after the watermark finalizes the corresponding window. The exact output timing depends on micro-batch execution and watermark advancement.

**Important:** Watermarking should not be the only late-data handling mechanism for banking, financial or sales reconciliation pipelines where every valid transaction must be accounted for.

Retain raw events in Bronze independently of the watermarked aggregation.

---

# 10. Delta MERGE vs Watermarking

| Feature                     | Delta MERGE                  | Watermarking                     |
| --------------------------- | ---------------------------- | -------------------------------- |
| Processing type             | Batch or micro-batch         | Stateful streaming               |
| Late data tolerance         | No inherent time limit       | Configured threshold             |
| Historical corrections      | Supported                    | Limited by retained state        |
| Duplicate handling          | Business key and version     | Requires deduplication operation |
| Memory management           | Not based on streaming state | Cleans up old state              |
| Financial reconciliation    | Highly suitable              | Insufficient on its own          |
| Real-time dashboards        | Supported                    | Highly suitable                  |
| Extremely late transactions | Can be processed             | May be dropped                   |

---

# 11. Monitor late-arriving data

A production pipeline should also provide operational visibility into delayed records.

**Databricks Cell — Python**

```python
late_arrival_report = (
    spark.table(f"{DB}.bronze_sales")
    .filter(F.col("is_late_arrival") == True)
    .groupBy("arrival_date")
    .agg(
        F.count("*").alias("late_records"),
        F.max("delay_days").alias("max_delay_days"),
        F.avg("delay_days").alias("avg_delay_days"),
        F.sum("amount").alias("late_record_amount")
    )
    .orderBy("arrival_date")
)

display(late_arrival_report)
```

### Categorize records by delay

```python
delay_report = (
    spark.table(f"{DB}.bronze_sales")
    .withColumn(
        "delay_category",
        F.when(
            F.col("delay_days") < 0,
            "Future dated"
        )
        .when(
            F.col("delay_days") == 0,
            "On time"
        )
        .when(
            F.col("delay_days") <= 2,
            "1-2 days late"
        )
        .when(
            F.col("delay_days") <= 7,
            "3-7 days late"
        )
        .otherwise("More than 7 days late")
    )
    .groupBy("delay_category")
    .count()
)

display(delay_report)
```

These are expected counts for the four sales files created in this lab. The Bronze metrics include duplicate and corrected records, so they should not be interpreted as unique business transactions.

---

# 12. Recommended production late-data policy

Different organizations define different thresholds based on their business SLAs.

| Delay                   | Recommended action                            |
| ----------------------- | --------------------------------------------- |
| Same day                | Normal processing                             |
| 1–2 days                | Automatically MERGE and refresh Gold          |
| 3–7 days                | Automatically process and generate warning    |
| 8–30 days               | Historical correction with audit notification |
| More than 30 days       | Controlled backfill or business approval      |
| Closed financial period | Follow financial adjustment policy            |
| Invalid data            | Quarantine and replay after correction        |

These thresholds are example business policies, not Databricks-imposed limitations.

## 13. Automate the pipeline using Databricks Workflows

Create a Databricks Lakeflow Job with the following tasks.

| Configuration           | Recommended value                          |
| ----------------------- | ------------------------------------------ |
| Trigger                 | File arrival or scheduled                  |
| Schedule                | Every 15 minutes, if required              |
| Maximum concurrent runs | 1                                          |
| Retry attempts          | 3                                          |
| Compute                 | Serverless jobs where supported            |
| Notifications           | Failure email or webhook                   |
| Checkpoint              | Persistent Unity Catalog Volume            |
| Gold processing         | Incremental using CDF                      |
| Audit                   | Pipeline control and reconciliation tables |

For a fully incremental production Silver layer, use a separate streaming checkpoint and `foreachBatch` MERGE, or track processed Bronze versions. This avoids repeatedly scanning the entire Bronze table.

---

# 14. Optional: Reset the lab for a fresh demonstration

Execute this cell only when you want to delete the dedicated lab data and restart from Cell 1.

```python
for table in [
    "bronze_sales",
    "silver_sales",
    "gold_daily_sales",
    "stream_hourly_sales"
]:
    spark.sql(f"DROP TABLE IF EXISTS {DB}.{table}")

spark.sql(f"""
DROP VOLUME IF EXISTS {DB}.sales_volume
""")

print("Lab resources removed")
```

Do not execute this against production tables or shared volumes.

---

# 15. Common interview questions and answers

### Q1. How do you handle late-arriving data in Databricks?

I use Auto Loader to incrementally ingest files into the Bronze layer, preserve event timestamps and ingestion timestamps, deduplicate records using business keys and source version timestamps, and use Delta MERGE to insert or update Silver records. I then use Change Data Feed to identify affected historical partitions or business dates and refresh the Gold aggregations.

### Q2. Does Auto Loader automatically handle late-arriving files?

Yes, Auto Loader can discover and ingest files arriving after their expected delivery date. However, it does not automatically correct historical aggregations or deduplicate business records across different files.

### Q3. How do you prevent late data from creating duplicates?

Use a unique business key, such as `order_id`, deduplicate incoming records using window functions and perform a Delta MERGE rather than a simple append into the Silver table.

### Q4. What if an older transaction arrives after a newer transaction?

Compare source update timestamps or source sequence numbers before updating the target. Never assume that the most recently ingested record is the most recent business version.

### Q5. What happens when data arrives after the watermark?

Depending on the streaming operation and watermark progression, the record may be dropped from the stateful aggregation. Therefore, retain raw data separately and implement a replay or historical correction mechanism.

### Q6. How do you avoid reprocessing the entire dataset?

Use incremental Bronze processing, Delta Change Data Feed, affected-date identification and targeted Gold MERGE operations.

### Q7. How do you handle late-arriving dimension data?

Use an inferred or unknown dimension member initially, then update the dimension and reconcile the corresponding fact records when the actual dimension data arrives. For historical dimension changes, implement SCD Type 2 with appropriate effective-date intervals.

---

## 16. Final production recommendations

| Layer         | Responsibility                                    |
| ------------- | ------------------------------------------------- |
| Landing       | Immutable source files                            |
| Bronze        | Preserve all raw records and arrival metadata     |
| Silver        | Validation, deduplication and version-aware MERGE |
| Gold          | Incremental historical corrections                |
| Control table | Processing versions, status and audit             |
| Monitoring    | Late arrivals, reconciliation and SLA violations  |
| Quarantine    | Invalid records and controlled replay             |

**The most important principle is to process data according to its business event time, not merely its ingestion time.**

Lab assumptions and limitations: I have used one record per `order_id`, source `updated_at` as the version indicator, immutable uniquely named CSV files, and simulated arrival dates extracted from filenames. In production, use actual ingestion timestamps and a reliable source sequence number where available. Conflicting records with identical source versions should be quarantined or resolved by a defined business rule. The code is designed for execution in a Unity Catalog-enabled Databricks environment, but I have not executed it against your live workspace.
