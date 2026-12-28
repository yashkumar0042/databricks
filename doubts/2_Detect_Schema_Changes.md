# How can we detect file schema changes before an automated job runs in Databricks?

In real-time projects, we implement a **Pre-Ingestion Schema Validation Framework** that validates incoming files against a predefined expected schema before allowing the main ETL pipeline to execute.

This is also known as **Schema Drift Detection**.

## 1. Real-time business scenario

Suppose a banking application delivers a customer CSV file every day at 6 AM, and the Databricks ETL pipeline runs at 7 AM.

### Expected file

```csv
customer_id,customer_name,age,salary
101,Rahul,30,50000
102,Priya,28,60000
```

### Incoming file the next day

```csv
customer_id,customer_name,salary,email
101,Rahul,50000,rahul@gmail.com
102,Priya,60000,priya@gmail.com
```

The source team has changed the file structure without informing the data engineering team.

| Column | Expected | Incoming | Status |
|---|---|---|---|
| customer_id | Yes | Yes | ✅ Matched |
| customer_name | Yes | Yes | ✅ Matched |
| age | Yes | No | ❌ Missing |
| salary | Yes | Yes | ✅ Matched |
| email | No | Yes | ❌ Additional |

Without validation, the pipeline might fail or load incorrect data.

## 2. Recommended architecture

```mermaid
flowchart TD
    A[Source System] --> B[Databricks Volume / S3]
    B --> C[Schema Validation Notebook]
    D[Expected Schema Metadata] --> C
    C --> E{Schema Valid?}
    E -->|Yes| F[Bronze Ingestion]
    F --> G[Silver Transformation]
    G --> H[Gold Aggregation]
    E -->|No| I[Log Schema Differences]
    I --> J[Send Email Alert]
    J --> K[Stop ETL Pipeline]
```

Databricks Lakeflow Jobs supports task dependencies, allowing downstream tasks to execute only when their prerequisite tasks succeed. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/run-if?trk=article-ssr-frontend-pulse_little-text-block\&utm_source=chatgpt.com)

## 3. What schema changes should we detect?

| Schema change | Example | Recommended action |
|---|---|---|
| New column | Addition of email | Review or approve |
| Missing column | Removal of salary | Fail |
| Data type incompatibility | Integer contains ABC | Fail |
| Column renamed | age → customer_age | Fail |
| Column order changed | age and salary swapped | Validate based on mapping |
| Duplicate columns | Two salary columns | Fail |
| Mandatory value missing | NULL customer_id | Fail |
| Empty file | No records | Fail or alert |

# 4. End-to-end practical lab

We will use a Databricks Unity Catalog Volume, PySpark and Delta tables. No external AWS setup is required.

## Step 1. Create a schema and volume

### Cell 1 — Python

```python
catalog = spark.sql(
    "SELECT current_catalog()"
).first()[0]

schema = "schema_validation_lab"
volume = "landing"

spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS `{catalog}`.{schema}
""")

spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    `{catalog}`.{schema}.{volume}
""")

base_path = f"/Volumes/{catalog}/{schema}/{volume}"

print(base_path)
```

**Expected output** assuming your current catalog is `workspace`.

```text
/Volumes/workspace/schema_validation_lab/landing
```

You need permission to create a schema and volume in the current catalog. Unity Catalog volumes support file access through `/Volumes/` paths. [Databricks on AWS](https://docs.databricks.com/aws/en/volumes/volume-files?utm_source=chatgpt.com)

## Step 2. Create sample incoming files

### Cell 2 — Valid file

```python
valid_data = """customer_id,customer_name,age,salary
101,Rahul,30,50000
102,Priya,28,60000
103,Amit,35,75000
"""

dbutils.fs.put(
    f"{base_path}/customers_valid.csv",
    valid_data,
    True
)
```

### Cell 3 — Invalid schema file

```python
invalid_data = """customer_id,customer_name,salary,email
101,Rahul,50000,rahul@gmail.com
102,Priya,60000,priya@gmail.com
"""

dbutils.fs.put(
    f"{base_path}/customers_invalid.csv",
    invalid_data,
    True
)
```

### Cell 4 — Invalid data type file

```python
type_error_data = """customer_id,customer_name,age,salary
101,Rahul,30,50000
102,Priya,ABC,60000
"""

dbutils.fs.put(
    f"{base_path}/customers_type_error.csv",
    type_error_data,
    True
)
```

## Step 3. Define the expected schema

In production, we generally maintain expected schemas in a metadata table so that multiple pipelines can reuse the same validation framework.

### Cell 5 — Create metadata table

```python
metadata_table = f"`{catalog}`.{schema}.schema_metadata"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {metadata_table}
(
    table_name STRING,
    column_name STRING,
    data_type STRING,
    is_nullable BOOLEAN,
    column_position INT
)
USING DELTA
""")

spark.sql(f"""
INSERT OVERWRITE TABLE {metadata_table}
VALUES
('customers','customer_id','INT',false,1),
('customers','customer_name','STRING',false,2),
('customers','age','INT',true,3),
('customers','salary','DOUBLE',true,4)
""")

display(spark.table(metadata_table))
```

**Expected output**

| table_name | column_name | data_type | is_nullable | column_position |
|---|---|---|---|---:|
| customers | customer_id | INT | false | 1 |
| customers | customer_name | STRING | false | 2 |
| customers | age | INT | true | 3 |
| customers | salary | DOUBLE | true | 4 |

The metadata table acts as a **data contract** between the source system and the data engineering team.

The overwrite command is intended only for this dedicated lab table.

## Step 4. Read the expected schema

### Cell 6

```python
metadata = (
    spark.table(metadata_table)
    .filter("table_name = 'customers'")
    .orderBy("column_position")
    .collect()
)

expected_columns = [
    row.column_name for row in metadata
]

expected_types = {
    row.column_name: row.data_type
    for row in metadata
}

print("Expected Columns:", expected_columns)
print("Expected Types:", expected_types)
```

**Expected output**

```text
Expected Columns: ['customer_id', 'customer_name', 'age', 'salary']

Expected Types: {
    'customer_id': 'INT',
    'customer_name': 'STRING',
    'age': 'INT',
    'salary': 'DOUBLE'
}
```

## Step 5. Detect missing and additional columns

### Cell 7

```python
import csv

file_path = f"{base_path}/customers_invalid.csv"

with open(file_path, "r", encoding="utf-8-sig") as file:
    actual_columns = next(csv.reader(file), [])

missing_columns = set(expected_columns) - set(actual_columns)

additional_columns = set(actual_columns) - set(expected_columns)

print("Expected Columns:", expected_columns)
print("Actual Columns:", actual_columns)
print("Missing Columns:", missing_columns)
print("Additional Columns:", additional_columns)
```

**Expected output**

```text
Expected Columns: ['customer_id', 'customer_name', 'age', 'salary']

Actual Columns: ['customer_id', 'customer_name', 'salary', 'email']

Missing Columns: {'age'}

Additional Columns: {'email'}
```

### How does it work?

| Expression | Purpose |
|---|---|
| `expected - actual` | Identifies missing columns |
| `actual - expected` | Identifies additional columns |
| `expected == actual` using lists | Checks names and column order |
| `len(actual) != len(set(actual))` | Detects duplicate columns |

This approach reads only the CSV header, making structural validation inexpensive even for large files.

## Step 6. Create a reusable schema validation function

### Cell 8

```python
import csv
from collections import Counter
from pyspark.sql import functions as F

def validate_schema(file_path, metadata):

    if not metadata:
        raise ValueError("Expected schema metadata is missing")

    expected_columns = [
        row.column_name for row in metadata
    ]

    with open(file_path, "r", encoding="utf-8-sig") as file:
        actual_columns = next(csv.reader(file), [])

    errors = []

    # Check empty file
    if not actual_columns:
        return ["Empty file or missing header"]

    # Check missing columns
    missing = set(expected_columns) - set(actual_columns)

    if missing:
        errors.append(f"Missing columns: {sorted(missing)}")

    # Check additional columns
    additional = set(actual_columns) - set(expected_columns)

    if additional:
        errors.append(f"Additional columns: {sorted(additional)}")

    # Check duplicate columns
    duplicates = [
        col for col, count in Counter(actual_columns).items()
        if count > 1
    ]

    if duplicates:
        errors.append(f"Duplicate columns: {duplicates}")

    # Check column order
    if not errors and expected_columns != actual_columns:
        errors.append("Column order has changed")

    # Stop before reading records if header is invalid
    if errors:
        return errors

    # Read all CSV columns as strings
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "FAILFAST")
        .csv(file_path)
    )

    checks = [F.count("*").alias("total_rows")]

    for row in metadata:

        name = row.column_name
        dtype = row.data_type

        value = F.col(name)

        blank = value.isNull() | (F.trim(value) == "")

        invalid_type = (
            ~blank &
            F.expr(f"try_cast(`{name}` AS {dtype})").isNull()
        )

        checks.append(
            F.count(
                F.when(invalid_type, 1)
            ).alias(f"{name}_type_error")
        )

        if not row.is_nullable:

            checks.append(
                F.count(
                    F.when(blank, 1)
                ).alias(f"{name}_null_error")
            )

    result = df.agg(*checks).first().asDict()

    if result["total_rows"] == 0:
        errors.append("File contains no data records")

    for key, count in result.items():

        if key != "total_rows" and count > 0:
            errors.append(f"{key}: {count} invalid records")

    return errors
```

### Why use `try_cast()`?

CSV files do not contain native column data types. We must validate whether their values can be converted into the expected data types.

| Incoming value | Expected type | Result |
|---|---|---|
| 30 | INT | 30 |
| ABC | INT | NULL |
| 50000 | DOUBLE | 50000.0 |
| XYZ | DOUBLE | NULL |

Unlike header validation, checking every value requires scanning the file.

## Step 7. Test all three scenarios

### Cell 9

```python
files = [
    "customers_valid.csv",
    "customers_invalid.csv",
    "customers_type_error.csv"
]

for file_name in files:

    path = f"{base_path}/{file_name}"

    errors = validate_schema(path, metadata)

    print(f"\nFile: {file_name}")

    if errors:
        print("VALIDATION FAILED")

        for error in errors:
            print(error)

    else:
        print("VALIDATION PASSED")
```

**Expected output**

```text
File: customers_valid.csv
VALIDATION PASSED

File: customers_invalid.csv
VALIDATION FAILED
Missing columns: ['age']
Additional columns: ['email']

File: customers_type_error.csv
VALIDATION FAILED
age_type_error: 1 invalid records
```

# 5. Automatically stop the ETL pipeline

This is the most important part of the implementation.

### Cell 10 — Fail the validation task

```python
file_path = f"{base_path}/customers_invalid.csv"

errors = validate_schema(file_path, metadata)

if errors:

    raise ValueError(
        "SCHEMA VALIDATION FAILED\n" +
        "\n".join(errors)
    )

print("Schema validation successful. Proceeding with ETL.")
```

**Expected output**

```text
ValueError: SCHEMA VALIDATION FAILED
Missing columns: ['age']
Additional columns: ['email']
```

The exception intentionally fails the notebook task.

**Important:** Avoid using `dbutils.notebook.exit("FAILED")` to signal failure. It returns an exit value and can leave the task marked successful. Raise an exception when the job must fail.

# 6. Configure automated execution in Databricks

Create separate notebooks for validation and ingestion.

Navigate to **Jobs & Pipelines → Create Job**.

Configure the following tasks.

| Task | Notebook | Depends on | Run if |
|---|---|---|---|
| Task 1 | 01_Schema_Validation | None | Scheduled |
| Task 2 | 02_Bronze_Ingestion | Task 1 | All succeeded |
| Task 3 | 03_Silver_Transformation | Task 2 | All succeeded |
| Task 4 | 04_Gold_Aggregation | Task 3 | All succeeded |
| Task 5 | 05_Log_Failure | Task 1 | At least one failed |

```mermaid
flowchart TD
    A[Daily Schedule] --> B[01 Schema Validation]
    B -->|Success| C[02 Bronze Ingestion]
    C --> D[03 Silver Transformation]
    D --> E[04 Gold Aggregation]
    B -->|Failure| F[05 Log Failure]
    F --> G[Notify Support Team]
```

For the scheduled validation notebook, include Cells 1, 6, 8 and 10, define `metadata_table` before Cell 6, and replace the hardcoded filename with the incoming file parameter. Run the sample file and metadata setup only once.

### Configure email notifications

1. Open the schema validation task.
2. Navigate to **Notifications**.
3. Click **Add notification**.
4. Enter the support team's email address.
5. Select **Failure**.
6. Save the task.

Databricks supports failure notifications at both job and task levels. 

## 7. What if validation must happen before the job itself starts?

There are two possible designs.

| Approach | Implementation |
|---|---|
| Single job | Validation runs as the first task, followed by ETL tasks |
| Separate jobs | A validation job triggers the main ETL job only after successful validation |

For the second approach, configure a **Run Job** task after successful validation.

```mermaid
flowchart LR
    A[Validation Job] --> B{Valid?}
    B -->|Yes| C[Trigger Main ETL Job]
    B -->|No| D[Send Alert]
```

In production, both jobs should reference the same immutable file or batch so that the validated file cannot be replaced before ingestion.

# 8. Other approaches available in Databricks

| Approach | Use case |
|---|---|
| Metadata-driven validation | Custom enterprise validation rules |
| Auto Loader schema evolution | Continuous file ingestion and schema drift |
| Delta schema enforcement | Prevent incompatible writes to Delta tables |
| Lakeflow pipeline expectations | Record-level data quality validation |
| Great Expectations | Advanced data quality frameworks |
| Parquet schema comparison | Validate embedded file schema before ingestion |

## 9. Interview-ready answer

> We implement a metadata-driven pre-ingestion validation framework in Databricks. We maintain the expected schema in a Delta metadata table and compare it against incoming files to identify missing columns, additional columns, duplicate columns, column order changes and incompatible data types.
>
> We configure the validation notebook as the first task in a Databricks Workflow. If validation fails, we log the differences, raise an exception and trigger an email notification. Downstream ETL tasks execute only after successful validation. This prevents incorrect data from entering the production pipeline.

**Production recommendation:** Maintain schema versions, validation audit logs, rejected-file quarantine and an approval process for legitimate schema changes.

The lab provides executable Databricks code and expected outputs. It has not been executed against your workspace.
