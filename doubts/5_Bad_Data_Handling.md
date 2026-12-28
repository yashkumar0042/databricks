# Databricks Data Quality Validation and Rejected Record Handling

The best approach for your requirement is the **Data Quarantine Pattern**, also known as the **Dead Letter Queue (DLQ) pattern**.

In this approach, every incoming record is validated against predefined data quality rules. Valid records are loaded into the target Delta table, while invalid records are stored separately with their rejection reasons.

Databricks also documents this pattern for separating valid and invalid records while allowing processing to continue. [Databricks on AWS](https://docs.databricks.com/aws/en/ldp/best-practices?utm_source=chatgpt.com)

## Download ready-to-execute lab

:chatgpt-content-reference{index="4"}[Databricks_Quarantine_Lab.ipynb](sandbox:/mnt/data/Databricks_Quarantine_Lab.ipynb)

The notebook includes:

- Automatic creation of sample CSV and JSON files.
- Unity Catalog Volume creation.
- Bronze, Silver and rejected Delta tables.
- Missing value and data type validation.
- Malformed JSON handling.
- Duplicate detection within and across batches.
- Multiple rejection reasons per record.
- Rejected records CSV export.
- Reprocessing corrected records.
- Duplicate-safe batch retries.
- Data reconciliation and automated assertions.

The validation and duplicate detection logic was tested successfully using local PySpark 4.0.1. The Databricks-specific Volume and Delta operations still need execution in a Databricks workspace.

---

# 1. Real-world business scenario

Consider an e-commerce company receiving daily order files from multiple vendors.

The source system sends CSV and JSON files containing customer orders.

The company wants to load these records into a Delta table for reporting and analytics.

However, some records contain incorrect information.

### Sample source data

| Order ID | Customer | Quantity | Amount |
|---|---|---:|---:|
| 101 | Asha | 2 | 500 |
| 102 | NULL | 1 | 150 |
| 103 | Ravi | two | 200 |
| 104 | Meera | 0 | -50 |
| 105 | Kiran | 1 | 300 |
| 105 | Kiran | 1 | 300 |
| 106 | Neha | 3 | abc |
| 107 | Dev | 1 | 120 |

### Business requirements

- Order ID must be present and valid.
- Customer name cannot be empty.
- Quantity must be a positive integer.
- Amount must be a positive decimal.
- Duplicate orders must be rejected.
- Invalid records must be available for investigation.
- Valid records must continue processing.
- Corrected records should be reprocessable.
- Re-executing a batch should not create duplicate records.

---

# 2. Recommended architecture

```mermaid
flowchart TD
    A[CSV and JSON Files] --> B[Databricks Volume or AWS S3]
    B --> C[Bronze Delta Table]
    C --> D[PySpark Data Quality Validation]
    D --> E{Validation Passed?}
    E -->|Yes| F[Silver Delta Table]
    E -->|No| G[Rejected Delta Table]
    F --> H[Gold Aggregations]
    H --> I[Business Dashboard]
    G --> J[Rejected CSV Export]
    G --> K[Data Quality Monitoring]
    J --> L[Data Correction]
    L --> B

    style C fill:#f5d5b5,color:#111
    style F fill:#c8e6c9,color:#111
    style G fill:#ffcdd2,color:#111
    style H fill:#fff2b2,color:#111
```

## Responsibilities of each layer

| Layer | Responsibility |
|---|---|
| Landing | Stores incoming CSV and JSON files |
| Bronze | Preserves original records |
| Validation | Applies technical and business rules |
| Silver | Stores validated, typed records |
| Rejected | Stores invalid records and reasons |
| Gold | Provides business-ready aggregations |
| Monitoring | Tracks rejection rates and pipeline health |

### Why maintain Bronze?

Suppose a record contains the following value.

```text
103,Ravi,two,200
```

If you directly convert `two` into an integer, the operation may fail or produce NULL depending on the conversion method.

By preserving the original record in Bronze, you can always identify what the source system actually supplied.

This is particularly useful for auditing, troubleshooting and reprocessing.

---

# 3. Types of data quality validations

| Validation | Example | Rejection reason |
|---|---|---|
| Mandatory field | Missing customer | MISSING_CUSTOMER |
| Data type | Quantity = two | INVALID_QTY |
| Numeric validation | Amount = abc | INVALID_AMOUNT |
| Range validation | Quantity = 0 | NON_POSITIVE_QTY |
| Business validation | Amount = -500 | NON_POSITIVE_AMOUNT |
| Duplicate within file | Repeated order ID | DUPLICATE_IN_BATCH |
| Duplicate across batches | Previously loaded order | ALREADY_LOADED |
| File parsing | Broken JSON | MALFORMED_RECORD |
| Decimal precision | Amount = 12.345 | INVALID_AMOUNT |
| Referential integrity | Unknown product ID | INVALID_PRODUCT |

The downloadable lab implements all the above categories except referential integrity, which requires a separate master dataset.

---

# 4. Different approaches available in Databricks

| Approach | Handles invalid records | Captures business reasons | Recommendation |
|---|---|---|---|
| `FAILFAST` | Stops processing | No | Strict ingestion |
| `DROPMALFORMED` | Discards malformed rows | No | Avoid for audit requirements |
| `PERMISSIVE` | Retains parsing failures when configured | Limited | Parsing stage |
| `badRecordsPath` | Captures supported parsing errors | Limited | Supplementary mechanism |
| Auto Loader rescued data | Captures certain schema mismatches | Limited | Schema evolution |
| Custom PySpark validation | Yes | Yes | **Recommended** |
| Lakeflow expectations | Yes, with quarantine design | Configurable | Declarative pipelines |

For your requirement, I recommend combining:

- Explicit schema handling.
- Permissive parsing.
- `try_cast()`.
- PySpark conditional expressions.
- Window functions.
- Separate Delta tables.
- Batch reconciliation.

---

# 5. Practical lab — End-to-end implementation

## Prerequisites

You need:

- Databricks workspace.
- Unity Catalog-enabled compute.
- Permission to create tables and volumes.
- A Python notebook.

The lab uses Databricks Volumes, so an additional AWS S3 connection is unnecessary.

## How to execute the complete notebook

1. Download the notebook provided above.
2. Open your Databricks workspace.
3. Navigate to **Workspace**.
4. Select **Import**.
5. Upload the `.ipynb` file.
6. Attach serverless or compatible compute.
7. Select **Run All**.

The notebook automatically creates its own sample files and tables.

The following simplified, independently executable lab explains the core implementation cell by cell.

---

# 6. Cell 1 — Import required libraries

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
```

### Explanation

- `functions` provides built-in Spark transformation functions.
- `Window` helps identify duplicate records.
- The implementation avoids Python UDFs so Spark can optimize the expressions.

---

# 7. Cell 2 — Create sample source records

```python
data = [
    ("101", "Asha", "2", "500"),
    ("102", None, "1", "150"),
    ("103", "Ravi", "two", "200"),
    ("104", "Meera", "0", "-50"),
    ("105", "Kiran", "1", "300"),
    ("105", "Kiran", "1", "300"),
    ("106", "Neha", "3", "abc"),
    ("107", "Dev", "1", "120"),
    (None, "Rahul", "2", "450"),
    ("109", "", "xyz", "-200"),
    ("110", "Priya", "4", "800")
]

columns = [
    "order_id",
    "customer",
    "quantity",
    "amount"
]

df = spark.createDataFrame(data, columns)

display(df)
```

### Expected output

| order_id | customer | quantity | amount |
|---|---|---|---|
| 101 | Asha | 2 | 500 |
| 102 | NULL | 1 | 150 |
| 103 | Ravi | two | 200 |
| 104 | Meera | 0 | -50 |
| 105 | Kiran | 1 | 300 |
| 105 | Kiran | 1 | 300 |
| 106 | Neha | 3 | abc |
| 107 | Dev | 1 | 120 |
| NULL | Rahul | 2 | 450 |
| 109 | | xyz | -200 |
| 110 | Priya | 4 | 800 |

Notice that all input columns are initially strings.

```python
df.printSchema()
```

### Output

```text
root
 |-- order_id: string (nullable = true)
 |-- customer: string (nullable = true)
 |-- quantity: string (nullable = true)
 |-- amount: string (nullable = true)
```

### Why initially read everything as a string?

Suppose the quantity column contains:

```text
10
20
ABC
40
```

Reading the original values as strings allows us to distinguish between:

- A missing value.
- An invalid numeric value.
- A valid numeric value.
- A value outside the supported range.

This makes rejection messages more meaningful.

---

# 8. How to read actual CSV and JSON files

When working with actual source files, replace Cell 2 with the appropriate reader.

## CSV file

```python
source_path = "/Volumes/workspace/default/orders/input_csv/"

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .load(source_path)
    .withColumn(
        "source_file",
        F.col("_metadata.file_path")
    )
)

display(df)
```

## JSON file

```python
source_path = "/Volumes/workspace/default/orders/input_json/"

source_schema = """
    order_id STRING,
    customer STRING,
    quantity STRING,
    amount STRING,
    _corrupt_record STRING
"""

df = (
    spark.read
    .format("json")
    .schema(source_schema)
    .option("mode", "PERMISSIVE")
    .option(
        "columnNameOfCorruptRecord",
        "_corrupt_record"
    )
    .load(source_path)
    .withColumn(
        "source_file",
        F.col("_metadata.file_path")
    )
)

display(df)
```

Replace the Volume paths with your actual source paths.

The downloadable notebook additionally preserves the original raw lines and explicitly handles malformed JSON.

---

# 9. Cell 3 — Add audit columns

```python
df_bronze = (
    df
    .withColumn(
        "batch_id",
        F.lit("BATCH_001")
    )
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "source_system",
        F.lit("ORDER_MANAGEMENT_SYSTEM")
    )
)

display(df_bronze)
```

### Purpose of audit columns

| Column | Purpose |
|---|---|
| batch_id | Identifies the incoming delivery |
| ingestion_timestamp | Records when processing occurred |
| source_system | Identifies the producer |
| source_file | Identifies the original file |
| rejection_timestamp | Records when rejection occurred |
| rejection_reason | Explains the failure |

These columns significantly simplify production troubleshooting.

---

# 10. Cell 4 — Safely convert data types using TRY_CAST

This is one of the most important steps.

```python
df_typed = (
    df_bronze
    .withColumn(
        "order_id_int",
        F.expr("try_cast(order_id AS BIGINT)")
    )
    .withColumn(
        "quantity_int",
        F.expr("try_cast(quantity AS INT)")
    )
    .withColumn(
        "amount_decimal",
        F.expr("try_cast(amount AS DECIMAL(12,2))")
    )
)

display(
    df_typed.select(
        "order_id",
        "quantity",
        "quantity_int",
        "amount",
        "amount_decimal"
    )
)
```

### Expected output

| order_id | quantity | quantity_int | amount | amount_decimal |
|---|---|---:|---|---:|
| 101 | 2 | 2 | 500 | 500.00 |
| 102 | 1 | 1 | 150 | 150.00 |
| 103 | two | NULL | 200 | 200.00 |
| 104 | 0 | 0 | -50 | -50.00 |
| 106 | 3 | 3 | abc | NULL |
| 109 | xyz | NULL | -200 | -200.00 |

## CAST vs TRY_CAST

| CAST | TRY_CAST |
|---|---|
| Can throw an exception for invalid values | Returns NULL for malformed values in supported conversions |
| May stop pipeline execution | Allows row validation to continue |
| Useful for trusted data | Useful for untrusted input |

For example:

```sql
SELECT try_cast('ABC' AS INT);
```

Output:

```text
NULL
```

Databricks supports `try_cast()` for safely handling malformed values and numeric overflow in supported type conversions. [Databricks on AWS](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_cast?utm_source=chatgpt.com)

---

# 11. Cell 5 — Apply data quality rules

We will generate a rejection reason for every failed validation.

```python
def is_missing(column_name):
    return (
        F.col(column_name).isNull() |
        (F.trim(F.col(column_name)) == "")
    )


df_validated = df_typed.withColumn(
    "rejection_reason",

    F.concat_ws(
        " | ",

        F.when(
            is_missing("order_id"),
            "MISSING_ORDER_ID"
        ).when(
            F.col("order_id_int").isNull(),
            "INVALID_ORDER_ID"
        ).when(
            F.col("order_id_int") <= 0,
            "NON_POSITIVE_ORDER_ID"
        ),

        F.when(
            is_missing("customer"),
            "MISSING_CUSTOMER"
        ),

        F.when(
            is_missing("quantity"),
            "MISSING_QUANTITY"
        ).when(
            F.col("quantity_int").isNull(),
            "INVALID_QUANTITY"
        ).when(
            F.col("quantity_int") <= 0,
            "NON_POSITIVE_QUANTITY"
        ),

        F.when(
            is_missing("amount"),
            "MISSING_AMOUNT"
        ).when(
            F.col("amount_decimal").isNull() |
            ~F.trim(F.col("amount")).rlike(
                r"^[+-]?[0-9]+([.][0-9]{1,2})?$"
            ),
            "INVALID_AMOUNT"
        ).when(
            F.col("amount_decimal") <= 0,
            "NON_POSITIVE_AMOUNT"
        )
    )
)

display(
    df_validated.select(
        "order_id",
        "customer",
        "quantity",
        "amount",
        "rejection_reason"
    )
)
```

### Expected output

| Order ID | Rejection reason |
|---|---|
| 101 | |
| 102 | MISSING_CUSTOMER |
| 103 | INVALID_QUANTITY |
| 104 | NON_POSITIVE_QUANTITY \| NON_POSITIVE_AMOUNT |
| 105 | |
| 105 | |
| 106 | INVALID_AMOUNT |
| 107 | |
| NULL | MISSING_ORDER_ID |
| 109 | MISSING_CUSTOMER \| INVALID_QUANTITY \| NON_POSITIVE_AMOUNT |
| 110 | |

## Why use `concat_ws()`?

Consider this record.

```text
109,,xyz,-200
```

It contains three errors.

- Customer name is missing.
- Quantity is invalid.
- Amount is negative.

Using `concat_ws()` allows us to capture all three errors in a single column.

```text
MISSING_CUSTOMER | INVALID_QUANTITY | NON_POSITIVE_AMOUNT
```

The source team can correct every issue in one attempt.

---

# 12. Cell 6 — Identify duplicate records

## Why not simply use dropDuplicates()?

```python
df.dropDuplicates(["order_id"])
```

This removes duplicate records, but you lose the opportunity to capture the discarded copies and their rejection reasons.

Instead, use a Window function with `row_number()`.

```python
window_spec = (
    Window
    .partitionBy("order_id_int")
    .orderBy(
        F.when(
            F.col("rejection_reason") == "",
            0
        ).otherwise(1),
        F.col("customer").asc_nulls_last(),
        F.col("quantity").asc_nulls_last(),
        F.col("amount").asc_nulls_last()
    )
)

df_ranked = df_validated.withColumn(
    "row_num",
    F.row_number().over(window_spec)
)

display(
    df_ranked.select(
        "order_id",
        "customer",
        "row_num",
        "rejection_reason"
    )
)
```

### Example output

| Order ID | Customer | row_num |
|---|---|---:|
| 105 | Kiran | 1 |
| 105 | Kiran | 2 |

Now identify duplicate records.

```python
df_final = df_ranked.withColumn(
    "rejection_reason",

    F.when(
        (F.col("row_num") > 1) &
        (F.col("rejection_reason") == ""),

        F.lit("DUPLICATE_RECORD")
    ).otherwise(
        F.col("rejection_reason")
    )
)
```

### Important production consideration

Suppose the source contains:

| Order ID | Customer | Quantity |
|---|---|---|
| 107 | Dev | wrong |
| 107 | Dev | 1 |

The valid record should be accepted.

The implementation prioritizes records that have already passed field validation, preventing an invalid copy from displacing a valid one.

For production systems, you should define the duplicate selection policy using a trusted event timestamp, source sequence or business version where available.

---

# 13. Cell 7 — Add validation status

```python
df_final = df_final.withColumn(
    "validation_status",

    F.when(
        F.col("rejection_reason") == "",
        "VALID"
    ).otherwise("REJECTED")
)

display(
    df_final.select(
        "order_id",
        "customer",
        "quantity",
        "amount",
        "validation_status",
        "rejection_reason"
    )
)
```

### Expected output

| Order ID | Status | Reason |
|---|---|---|
| 101 | VALID | |
| 102 | REJECTED | MISSING_CUSTOMER |
| 103 | REJECTED | INVALID_QUANTITY |
| 104 | REJECTED | NON_POSITIVE_QUANTITY \| NON_POSITIVE_AMOUNT |
| 105 | VALID | |
| 105 | REJECTED | DUPLICATE_RECORD |
| 106 | REJECTED | INVALID_AMOUNT |
| 107 | VALID | |
| NULL | REJECTED | MISSING_ORDER_ID |
| 109 | REJECTED | Multiple validation failures |
| 110 | VALID | |

---

# 14. Cell 8 — Separate good and rejected records

## Valid records

```python
df_good = (
    df_final
    .filter(
        F.col("validation_status") == "VALID"
    )
    .select(
        F.col("order_id_int").alias("order_id"),
        F.trim("customer").alias("customer"),
        F.col("quantity_int").alias("quantity"),
        F.col("amount_decimal").alias("amount"),
        "batch_id",
        "ingestion_timestamp",
        "source_system"
    )
)

display(df_good)
```

### Expected output

| Order ID | Customer | Quantity | Amount |
|---|---|---:|---:|
| 101 | Asha | 2 | 500.00 |
| 105 | Kiran | 1 | 300.00 |
| 107 | Dev | 1 | 120.00 |
| 110 | Priya | 4 | 800.00 |

## Rejected records

```python
df_rejected = (
    df_final
    .filter(
        F.col("validation_status") == "REJECTED"
    )
    .withColumn(
        "rejection_timestamp",
        F.current_timestamp()
    )
    .select(
        "order_id",
        "customer",
        "quantity",
        "amount",
        "batch_id",
        "source_system",
        "rejection_reason",
        "rejection_timestamp"
    )
)

display(df_rejected)
```

### Expected output

| Order ID | Customer | Quantity | Amount | Rejection reason |
|---|---|---|---|---|
| 102 | NULL | 1 | 150 | MISSING_CUSTOMER |
| 103 | Ravi | two | 200 | INVALID_QUANTITY |
| 104 | Meera | 0 | -50 | NON_POSITIVE_QUANTITY \| NON_POSITIVE_AMOUNT |
| 105 | Kiran | 1 | 300 | DUPLICATE_RECORD |
| 106 | Neha | 3 | abc | INVALID_AMOUNT |
| NULL | Rahul | 2 | 450 | MISSING_ORDER_ID |
| 109 | | xyz | -200 | MISSING_CUSTOMER \| INVALID_QUANTITY \| NON_POSITIVE_AMOUNT |

Notice that rejected records preserve their original values, including `two`, `abc` and `xyz`.

---

# 15. Cell 9 — Write valid records into a Delta table

For this simplified lab, generate unique table names to avoid overwriting existing data.

```python
from uuid import uuid4

lab_id = uuid4().hex[:8]

good_table = f"dq_orders_{lab_id}"
rejected_table = f"dq_rejected_{lab_id}"

(
    df_good.write
    .format("delta")
    .mode("errorifexists")
    .saveAsTable(good_table)
)

print("Created table:", good_table)
```

Verify the results.

```python
display(
    spark.sql(
        f"""
        SELECT *
        FROM {good_table}
        ORDER BY order_id
        """
    )
)
```

The target Delta table contains only validated records.

---

# 16. Cell 10 — Write rejected records into a Delta table

```python
(
    df_rejected.write
    .format("delta")
    .mode("errorifexists")
    .saveAsTable(rejected_table)
)

print("Created table:", rejected_table)
```

Verify the rejected records.

```python
display(
    spark.sql(
        f"""
        SELECT *
        FROM {rejected_table}
        ORDER BY order_id
        """
    )
)
```

## Why prefer a rejected Delta table?

| Feature | Delta table | CSV file |
|---|---|---|
| ACID transactions | Yes | No |
| SQL querying | Native | Requires file reading |
| Update and correction | Supported | Requires rewriting |
| Time travel | Supported | No |
| Schema enforcement | Supported | No |
| Audit and history | Supported | Limited |
| Dashboard integration | Convenient | Requires additional processing |
| Sharing with vendors | Requires suitable access | Convenient |

**Recommendation:** Maintain the rejected Delta table as the primary rejection history and generate CSV exports whenever the source team requires them.

---

# 17. Cell 11 — Export rejected records into CSV

Create a managed Volume for the simplified lab.

```python
catalog = spark.sql(
    "SELECT current_catalog()"
).first()[0]

schema = spark.sql(
    "SELECT current_schema()"
).first()[0]

volume_name = f"dq_export_{lab_id}"

spark.sql(
    f"""
    CREATE VOLUME
    `{catalog}`.`{schema}`.`{volume_name}`
    """
)

export_path = (
    f"/Volumes/{catalog}/{schema}/"
    f"{volume_name}/rejected/BATCH_001/"
)

print(export_path)
```

Write rejected records.

```python
(
    spark.table(rejected_table)
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(export_path)
)
```

Verify the generated files.

```python
display(
    dbutils.fs.ls(export_path)
)
```

### Example output

```text
part-00000-xxxxx.csv
_SUCCESS
```

Spark generates a directory containing CSV part files.

### Why use `coalesce(1)`?

It produces one output partition, which is convenient for sharing small rejection reports.

Avoid `coalesce(1)` for large rejection datasets because it can become a performance bottleneck.

---

# 18. Cell 12 — Perform data reconciliation

Reconciliation ensures that every input record is accounted for.

The fundamental rule is:

\[
\text{Source Count} =
\text{Accepted Count} + \text{Rejected Count}
\]

```python
source_count = df_bronze.count()

good_count = spark.table(
    good_table
).count()

rejected_count = spark.table(
    rejected_table
).count()

print("Source records:", source_count)
print("Valid records:", good_count)
print("Rejected records:", rejected_count)

assert source_count == good_count + rejected_count, (
    "Data reconciliation failed"
)

print("Reconciliation successful")
```

### Expected output

```text
Source records: 11
Valid records: 4
Rejected records: 7
Reconciliation successful
```

Calculate the rejection percentage.

```python
rejection_percentage = (
    round(
        rejected_count / source_count * 100,
        2
    )
    if source_count else 0
)

print(
    "Rejection percentage:",
    rejection_percentage,
    "%"
)
```

### Output

```text
Rejection percentage: 63.64 %
```

## Data quality summary

| Metric | Value |
|---|---:|
| Total source records | 11 |
| Valid records | 4 |
| Rejected records | 7 |
| Acceptance rate | 36.36% |
| Rejection rate | 63.64% |
| Reconciliation | PASSED |

The intentionally high rejection rate demonstrates multiple failure scenarios.

---

# 19. Cell 13 — Generate rejection analysis

Management may want to understand the most common reasons for data rejection.

```python
df_error_summary = (
    spark.table(rejected_table)
    .select(
        F.explode(
            F.split(
                F.col("rejection_reason"),
                r" \| "
            )
        ).alias("error_type")
    )
    .groupBy("error_type")
    .count()
    .orderBy(F.desc("count"))
)

display(df_error_summary)
```

### Expected output

| Error type | Count |
|---|---:|
| MISSING_CUSTOMER | 2 |
| INVALID_QUANTITY | 2 |
| NON_POSITIVE_AMOUNT | 2 |
| NON_POSITIVE_QUANTITY | 1 |
| DUPLICATE_RECORD | 1 |
| INVALID_AMOUNT | 1 |
| MISSING_ORDER_ID | 1 |

There are seven rejected records but ten individual validation failures because some records fail multiple rules.

This information can be used to create a Databricks SQL data quality dashboard.

---

# 20. Handling duplicates across multiple batches

The previous simplified example identifies duplicates within the current batch.

In production, we also need to identify records already loaded into the target table.

### Existing target table

| Order ID | Customer |
|---|---|
| 101 | Asha |
| 105 | Kiran |
| 107 | Dev |
| 110 | Priya |

### Incoming next batch

| Order ID | Customer | Expected result |
|---|---|---|
| 101 | Asha | Reject |
| 111 | Aman | Accept |
| 112 | Suman | Accept |

## Practical implementation using anti and semi joins

```python
new_data = [
    (101, "Asha", 2, 500),
    (111, "Aman", 1, 700),
    (112, "Suman", 3, 900)
]

new_df = spark.createDataFrame(
    new_data,
    ["order_id", "customer", "quantity", "amount"]
)

existing_ids = (
    spark.table(good_table)
    .select("order_id")
    .distinct()
)
```

### Identify new records

```python
new_records = new_df.join(
    existing_ids,
    on="order_id",
    how="left_anti"
)

display(new_records)
```

Output:

| Order ID | Customer | Quantity | Amount |
|---|---|---:|---:|
| 111 | Aman | 1 | 700 |
| 112 | Suman | 3 | 900 |

### Identify existing duplicate records

```python
existing_duplicates = (
    new_df.join(
        existing_ids,
        on="order_id",
        how="left_semi"
    )
    .withColumn(
        "rejection_reason",
        F.lit("ALREADY_LOADED")
    )
)

display(existing_duplicates)
```

Output:

| Order ID | Customer | Rejection reason |
|---|---|---|
| 101 | Asha | ALREADY_LOADED |

This approach assumes an insert-only business process. If existing orders can legitimately change, use version-aware `MERGE` logic instead.

---

# 21. How to prevent duplicates when a job is retried

Consider the following production scenario.

1. The job receives 10,000 records.
2. It writes 9,500 valid records.
3. The rejected table write fails.
4. Databricks retries the job.
5. A simple append writes the same valid records again.

This is an idempotency problem.

## Recommended solution — Batch-based selective overwrite

Use a stable batch identifier and Delta `replaceWhere`.

```python
batch_id = "BATCH_001"

(
    df_good.write
    .format("delta")
    .mode("overwrite")
    .option(
        "replaceWhere",
        f"batch_id = '{batch_id}'"
    )
    .saveAsTable(good_table)
)
```

Apply the same logic to rejected records.

```python
(
    df_rejected.write
    .format("delta")
    .mode("overwrite")
    .option(
        "replaceWhere",
        f"batch_id = '{batch_id}'"
    )
    .saveAsTable(rejected_table)
)
```

`replaceWhere` atomically replaces matching records within an individual Delta table. [Databricks on AWS](https://docs.databricks.com/aws/en/delta/selective-overwrite?utm_source=chatgpt.com)

### Important considerations

- Use the same batch ID for retries.
- Use a new batch ID for a genuinely new delivery.
- Ensure the batch input remains immutable.
- Exclude the current batch when checking previously loaded IDs.
- Prevent concurrent jobs from processing overlapping keys.
- Remember that separate Delta table writes can succeed or fail independently.

The downloadable notebook addresses these concerns through a materialized validation decisions table and sequential batch processing.

---

# 22. How to reprocess rejected records

Suppose the rejected table contains:

| Order ID | Customer | Quantity | Amount | Reason |
|---|---|---:|---:|---|
| 102 | NULL | 1 | 150 | MISSING_CUSTOMER |

The source team corrects the record.

| Order ID | Customer | Quantity | Amount |
|---|---|---:|---:|
| 102 | Sam | 1 | 150 |

The corrected record should be submitted as a new delivery.

```mermaid
flowchart TD
    A[Rejected Delta Table] --> B[Export Rejection Report]
    B --> C[Source Team Corrects Data]
    C --> D[New Delivery Batch]
    D --> E[Execute Validation Rules]
    E --> F{Valid?}
    F -->|Yes| G[Silver Delta Table]
    F -->|No| H[New Rejection Entry]
    G --> I[Record Resolution Status]

    style A fill:#ffcdd2,color:#111
    style G fill:#c8e6c9,color:#111
```

For production systems, consider maintaining the following additional columns.

| Column | Example |
|---|---|
| rejection_id | REJ_10001 |
| original_batch_id | BATCH_001 |
| rejection_status | RESOLVED |
| corrected_batch_id | BATCH_002 |
| retry_count | 1 |
| resolved_timestamp | Processing timestamp |
| resolved_by | Source team |

Preserve the original rejection history for auditing.

---

# 23. Production monitoring and alerting

You can configure a rejection threshold based on business requirements.

### Example policy

| Rejection rate | Action |
|---|---|
| 0% | Successful |
| Up to 5% | Continue processing |
| Above 5% to 10% | Warning notification |
| Above 10% | Critical notification |
| 100% | Investigate source immediately |

These are illustrative thresholds and should be agreed upon with business owners.

```python
if rejection_percentage == 100:

    print("CRITICAL: All records rejected")

elif rejection_percentage > 10:

    print("CRITICAL: High rejection rate")

elif rejection_percentage > 5:

    print("WARNING: Data quality threshold exceeded")

else:

    print("Data quality within acceptable limits")
```

For automated email notifications, persist these metrics into a Delta audit table and configure a Databricks SQL alert against the latest completed batch.

This allows valid records to load while the data quality team receives an alert.

---

# 24. Expected results from the downloadable notebook

The full notebook contains additional CSV and JSON scenarios beyond the simplified example above.

| Execution | Input | Accepted | Rejected |
|---|---:|---:|---:|
| Batch A | 14 | 4 | 10 |
| Batch A retry | 14 | 4 | 10 |
| Batch B corrections | 3 | 2 | 1 |
| **Final unique deliveries** | **17** | **6** | **11** |

The retry does not increase the final record count.

Expected final output:

```text
PASS • 17 lines, 6 unique orders, 11 rejects, INR 1,395
```

The notebook assumes single-line CSV records with a fixed header and one JSON object per line. Multiline CSV fields, JSON arrays and strict file-width validation require additional parsing rules.

---

# 25. Interview-ready answer

**Question:** How do you handle bad records while loading CSV or JSON files into Delta tables in Databricks?

**Answer:**

I implement a data quarantine pattern using the Medallion architecture. First, I preserve the incoming records in the Bronze layer along with source file information, batch ID and ingestion timestamp.

I then perform mandatory field checks, safe data type conversions using `TRY_CAST`, business rule validations and duplicate detection using Window functions.

I capture all failed validation rules in a rejection reason column using `when()` and `concat_ws()`.

Valid records are written into the Silver Delta table, while invalid records are stored in a separate rejected Delta table with their original values and rejection reasons.

I also implement batch-level reconciliation, idempotent writes, rejection-rate monitoring, automated alerts and a mechanism to reprocess corrected records.

This ensures that bad records do not interrupt valid data processing while maintaining traceability and auditability.
