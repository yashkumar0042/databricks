# **Databricks OPTIMIZE – File Compaction Practical Lab**

## **1. What is OPTIMIZE in Databricks?**

`OPTIMIZE` is a Delta Lake maintenance command that rewrites data files to improve their physical layout and reduce the small-file problem.

When a Delta table receives frequent inserts, updates, streaming data or incremental loads, it can accumulate many small Parquet files.

Reading thousands of small files creates additional overhead for Spark, including file discovery, file opening, metadata processing and task scheduling.

`OPTIMIZE` combines eligible small files into fewer, larger files using a process called **bin packing**.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **OPTIMIZE architecture – Before and after**

Many small Parquet files are rewritten into fewer, larger Parquet files. The logical data remains unchanged.

### **What does OPTIMIZE change?**

| Parameter             | Before OPTIMIZE  | After OPTIMIZE                     |
| --------------------- | ---------------- | ---------------------------------- |
| Number of records     | 1,000,000        | 1,000,000                          |
| Number of files       | Many             | Fewer                              |
| Average file size     | Small            | Larger                             |
| Table schema          | Same             | Same                               |
| Data values           | Same             | Same                               |
| File-reading overhead | Higher           | Generally lower                    |
| Delta table version   | Existing version | New version if files are rewritten |

**OPTIMIZE changes how data is physically stored, not the actual business data.**

# **2. Hands-on Databricks notebook**

In this practical demonstration, we will simulate an e-commerce application that inserts order data into a Delta table in multiple batches.

Total records

# **1,000,000**

Incremental batches

# **10**

Records per batch

# **100,000**

Storage format

# **Delta Lake**

### **Notebook execution workflow**

**1**

**Create Delta table**

Disable automatic compaction where supported

**2**

**Insert 1 million records**

Generate small files through 10 separate writes

**3**

**Inspect table before OPTIMIZE**

File count, size, records and query performance

**4**

**Execute OPTIMIZE**

Rewrite small files into larger files

**5**

**Inspect table after OPTIMIZE**

Compare file count, size and query performance

**6**

**Validate data and history**

Confirm that records remain unchanged

### **Prerequisites**

- Databricks Free Edition or a regular Databricks workspace.
- Create a new notebook and select **Python** as the default language.
- Connect to serverless compute or compatible Databricks compute.
- Ensure that you have permission to create tables in your current schema.
- No additional Python packages are required.

The notebook uses `spark.sql()` to execute SQL commands and Python to capture the before-and-after metrics. It avoids SparkContext and restricted Spark session configurations, making it suitable for Free Edition serverless compute.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



**Note:** The sample outputs below are illustrative, not results from a live Databricks execution. Record counts are deterministic, but file counts, storage sizes and execution times depend on your environment.

## **3. Download the ready-to-execute Databricks notebook**

**Databricks OPTIMIZE Practical Lab**

Python notebook · 12 practical steps · 1 million records · SQL commands · Output explanations

&#x20; Download Databricks Notebook

To import the notebook, go to **Workspace → Import → Upload the downloaded .py file → Import → Connect to compute → Run cells individually.**

The notebook automatically creates a uniquely named table so that you do not accidentally overwrite existing data.

# **4. Cell-by-cell practical demonstration**

## **Cell 1: Initialize the environment**

```
from uuid import uuid4from time import perf_counterctx = spark.sql("""    SELECT current_catalog() AS catalog_name,           current_schema() AS schema_name""").first()catalog, schema = ctx.catalog_name, ctx.schema_namename = "optimize_orders_demo_" + uuid4().hex[:8]def quote_identifier(value):    return "`" + value.replace("`", "``") + "`"TABLE = ".".join(    quote_identifier(x)    for x in (catalog, schema, name))BATCH_SIZE = 100_000BATCHES = 10print("Table:", TABLE)print("Planned rows:", BATCH_SIZE * BATCHES)
```

**Sample output:**

```
Table: `workspace`.`default`.`optimize_orders_demo_a12b34cd`
Planned rows: 1000000
```

**Explanation:** We are going to create 10 lakh records in 10 separate batches. Multiple write transactions help us simulate the small-file problem encountered in real-time production applications.

## **Cell 2: Create a Delta table**

```
spark.sql(f"""CREATE TABLE {TABLE} (    order_id BIGINT,    customer_id BIGINT,    amount BIGINT,    status STRING,    payload STRING)USING DELTATBLPROPERTIES (    'delta.autoOptimize.optimizeWrite' = 'false',    'delta.autoOptimize.autoCompact' = 'false')""").collect()try:    spark.sql(f"""        ALTER TABLE {TABLE}        DISABLE PREDICTIVE OPTIMIZATION    """).collect()    print("Predictive optimization disabled.")except Exception as e:    print("Could not disable predictive optimization:", str(e)[:350])display(    spark.sql(f"DESCRIBE DETAIL {TABLE}")    .select("format", "numFiles",            "sizeInBytes", "partitionColumns")
```

**Expected output:**

| format | numFiles | sizeInBytes | partitionColumns |
| ------ | -------- | ----------- | ---------------- |
| delta  | 0        | 0           | []               |

### **Why disable automatic optimization?**

| Property                | Purpose                                                   |
| ----------------------- | --------------------------------------------------------- |
| `optimizeWrite`         | Optimizes file creation during writes.                    |
| `autoCompact`           | Automatically combines eligible small files after writes. |
| Predictive optimization | Automatically performs table maintenance operations.      |

We disable these features where supported because we deliberately want to generate small files for this demonstration. In production, disabling them is generally unnecessary.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **Cell 3: Insert 1 million records in multiple batches**

```
assert spark.sql(    f"SELECT COUNT(*) AS n FROM {TABLE}").first().n == 0, "Table already contains data."for i in range(BATCHES):    start = i * BATCH_SIZE    end = (i + 1) * BATCH_SIZE    spark.sql(f"""        INSERT INTO {TABLE}        SELECT            id AS order_id,            pmod(id, 10000) AS customer_id,            100 + pmod(id, 1000) AS amount,            CASE pmod(id, 3)                WHEN 0 THEN 'PLACED'                WHEN 1 THEN 'SHIPPED'                ELSE 'DELIVERED'            END AS status,            sha2(CAST(id AS STRING), 256) AS payload        FROM range({start}, {end}, 1, 2)    """).collect()
```

**Expected output:**

```
Batch 1/10: IDs 0 to 99999 inserted
Batch 2/10: IDs 100000 to 199999 inserted
Batch 3/10: IDs 200000 to 299999 inserted
Batch 4/10: IDs 300000 to 399999 inserted
Batch 5/10: IDs 400000 to 499999 inserted
Batch 6/10: IDs 500000 to 599999 inserted
Batch 7/10: IDs 600000 to 699999 inserted
Batch 8/10: IDs 700000 to 799999 inserted
Batch 9/10: IDs 800000 to 899999 inserted
Batch 10/10: IDs 900000 to 999999 inserted
```

### **Explanation**

The syntax of `range()` is:

```
range(start, end, step, numPartitions)
```

We are requesting two source partitions per batch. Assuming each partition produces one output file, ten batches could generate 20 Parquet files. Actual file counts may differ because Databricks can adjust write partitioning.

The SHA-256 payload creates additional data volume and avoids generating an unrealistically small, highly compressible dataset.

### **How incremental ingestion creates small files**

## **Cell 4: Verify the records and table metadata**

```
display(spark.sql(f"""    SELECT order_id, customer_id, amount, status    FROM {TABLE}    ORDER BY order_id    LIMIT 5"""))
```

**Expected output:**

| order_id | customer_id | amount | status    |
| -------- | ----------- | ------ | --------- |
| 0        | 0           | 100    | PLACED    |
| 1        | 1           | 101    | SHIPPED   |
| 2        | 2           | 102    | DELIVERED |
| 3        | 3           | 103    | PLACED    |
| 4        | 4           | 104    | SHIPPED   |

Capture the record count and business metrics:

```
validation_sql = f"""    SELECT        COUNT(*) AS row_count,        COUNT(DISTINCT order_id) AS distinct_ids,        SUM(amount) AS total_amount,        MIN(order_id) AS min_id,        MAX(order_id) AS max_id    FROM {TABLE}"""rows_before = spark.sql(validation_sql).first()display(spark.createDataFrame([rows_before]))
```

**Expected output:**

| Metric       | Value       |
| ------------ | ----------- |
| row_count    | 1,000,000   |
| distinct_ids | 1,000,000   |
| total_amount | 599,500,000 |
| min_id       | 0           |
| max_id       | 999,999     |

Now capture the physical table information:

```
def table_stats():    return (        spark.sql(f"DESCRIBE DETAIL {TABLE}")        .select("numFiles", "sizeInBytes")        .first()        .asDict()    )before = table_stats()print("Active files:", before["numFiles"])print(    "Active size (MiB):",    round(before["sizeInBytes"] / 1024**2, 2))
```

**Sample output:**

```
Active files: 20
Active size (MiB): 48.0
```

### **Understanding DESCRIBE DETAIL**

`DESCRIBE DETAIL` returns information about the physical and logical metadata of the Delta table, including its active data file count, size and partition columns.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



At this stage, our example has 20 active files containing 1 million records.

## **Cell 5: View the actual Parquet files before OPTIMIZE**

This is one of the most important cells for a live training demonstration.

Databricks provides a hidden `_metadata` column through which we can inspect the physical files associated with records.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



```
def file_inventory():    return spark.sql(f"""        SELECT            _metadata.file_path AS file_path,            COUNT(*) AS rows_in_file,            MAX(_metadata.file_size)                AS file_bytes,            ROUND(                MAX(_metadata.file_size) / 1048576.0,                2            ) AS file_mib        FROM {TABLE}        GROUP BY _metadata.file_path        ORDER BY file_path    """)display(file_inventory())
```

**Sample output (file paths shortened):**

| Parquet file           | Rows in file  | Size (MiB) |
| ---------------------- | ------------- | ---------- |
| part-00000-abc.parquet | 50,000        | 2.40       |
| part-00001-def.parquet | 50,000        | 2.40       |
| part-00000-ghi.parquet | 50,000        | 2.40       |
| part-00001-jkl.parquet | 50,000        | 2.40       |
| part-00000-mno.parquet | 50,000        | 2.40       |
| ...                    | ...           | ...        |
| **Total: 20 files**    | **1,000,000** | **48.00**  |

### **Physical file distribution before OPTIMIZE**

Illustrative file sizes in MiB

Active files

# **20**

Average file size

# **2.4 MiB**

**Explanation:** Even though we have only one Delta table, its data is physically distributed across multiple Parquet files.

This is the situation that `OPTIMIZE` attempts to improve.

## **Cell 6: Execute a business query before OPTIMIZE**

Find all the orders having an amount greater than or equal to 900.

```
query = f"""    SELECT        COUNT(*) AS orders,        SUM(amount) AS total_amount    FROM {TABLE}    WHERE amount >= 900"""def run_query():    start_time = perf_counter()    result = spark.sql(query).collect()    elapsed = perf_counter() - start_time    print(f"Elapsed seconds: {elapsed:.3f}")    display(spark.createDataFrame(result))    return result, elapsedresult_before, seconds_before = run_query()
```

**Expected query output:**

| orders  | total_amount |
| ------- | ------------ |
| 200,000 | 199,900,000  |

**Illustrative execution time:**

```
Elapsed seconds: 4.200
```

Spark must process the relevant files to calculate the result.

With many small files, some of the execution overhead comes from discovering, opening and reading those files.

## **Cell 7: Execute OPTIMIZE**

This is the main command of the practical demonstration.

### **SQL syntax**

```
OPTIMIZE table_name;
```

### **Execute in the Python notebook**

```
optimize_result = spark.sql(f"""    OPTIMIZE {TABLE}""")display(optimize_result)
```

**Sample output (simplified from the nested metrics):**

| Metric                         | Value    |
| ------------------------------ | -------- |
| numFilesAdded                  | 2        |
| numFilesRemoved                | 20       |
| Average removed file size      | 2.4 MiB  |
| Average added file size        | 22.5 MiB |
| Number of partitions optimized | 1        |

The actual output contains nested file statistics. Expand the `metrics` field in the Databricks result grid to inspect them.

### **What happened internally?**

Delta Lake does not simply append the bytes of multiple Parquet files together. It reads the selected data and writes new, larger Parquet files, then commits the file changes to the transaction log.

Old files are removed from the current logical snapshot but are not immediately physically deleted.

## **Cell 8: Verify file count after OPTIMIZE**

```
after = table_stats()print("Active files after:", after["numFiles"])print(    "Active size (MiB):",    round(after["sizeInBytes"] / 1024**2, 2))display(file_inventory())
```

**Sample output:**

```
Active files after: 2
Active size (MiB): 45.0
```

| Parquet file               | Rows in file  | Size (MiB) |
| -------------------------- | ------------- | ---------- |
| part-00000-opt-xyz.parquet | 500,000       | 22.50      |
| part-00001-opt-pqr.parquet | 500,000       | 22.50      |
| **Total: 2 files**         | **1,000,000** | **45.00**  |

### **Visible difference after OPTIMIZE**

Before — 20 small files

**OPTIMIZE**

After — 2 larger files

**Parquet file 1**

# **22.5 MiB**

500,000 records\*

**Parquet file 2**

# **22.5 MiB**

500,000 records\*

File count reduction

# **90%**

Records lost

# **0**

\*Illustrative distribution. OPTIMIZE balances file sizes rather than guaranteeing equal row counts.

## **Cell 9: Execute the same query after OPTIMIZE**

```
result_after, seconds_after = run_query()rows_after = spark.sql(validation_sql).first()display(spark.createDataFrame([rows_after]))assert rows_before == rows_afterassert result_before == result_afterassert rows_after.row_count == BATCH_SIZE * BATCHESprint("PASS: Validation metrics and query results match.")
```

**Expected output:**

| orders  | total_amount |
| ------- | ------------ |
| 200,000 | 199,900,000  |

```
Elapsed seconds: 1.800
PASS: Validation metrics and query results match.
```

The execution time shown is an example, not a guaranteed performance improvement.

### **Why can performance improve?**

Spark now has fewer files to discover and open. This can reduce file-reading overhead.

However, the number of records processed may remain the same. Plain `OPTIMIZE` does not automatically introduce business-key-based data skipping.

## **Cell 10: Generate before-and-after comparison**

```
def avg_mib(s):    return round(        s["sizeInBytes"]        / max(s["numFiles"], 1)        / 1024**2,        3    )comparison = spark.createDataFrame([    (        "Before",        before["numFiles"],        round(before["sizeInBytes"] / 1024**2, 3),        avg_mib(before),        rows_before.row_count,        round(seconds_before, 3)    ),    (        "After",        after["numFiles"],        round(after["sizeInBytes"] / 1024**2, 3),        avg_mib(after),        rows_after.row_count,        round(seconds_after, 3)    )], [    "stage",    "active_files",    "active_mib",    "average_file_mib",    "row_count",    "query_seconds"])display(comparison)
```

**Sample output:**

| Metric               | Before    | After     |
| -------------------- | --------- | --------- |
| Total records        | 1,000,000 | 1,000,000 |
| Active Parquet files | 20        | 2         |
| Active table size    | 48 MiB    | 45 MiB    |
| Average file size    | 2.4 MiB   | 22.5 MiB  |
| Query execution time | 4.2 sec   | 1.8 sec   |

### **Number of Parquet files**

Before OPTIMIZE

**20 files**

After OPTIMIZE

**2 files**

### **Average Parquet file size**

Before OPTIMIZE

**2.4 MiB**

After OPTIMIZE

**22.5 MiB**

### **Query execution time**

Before OPTIMIZE

**4.2 seconds**

After OPTIMIZE

**1.8 seconds**

Illustrative results. Your notebook generates the comparison using actual runtime metrics.

### **How to create this visualization inside Databricks**

In the output of `display(comparison)`, click the option to add a visualization. Select Bar Chart, configure the X-axis as `stage` and the Y-axis as `active_files`.

You can create similar charts for `average_file_mib` and `query_seconds`.

For more reliable performance analysis on serverless compute, click **See performance** below the query cell and inspect scan and I/O metrics in the query profile.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **Cell 11: Verify OPTIMIZE using DESCRIBE HISTORY**

```
display(    spark.sql(f"DESCRIBE HISTORY {TABLE}")    .selectExpr(        "version",        "timestamp",        "operation",        "operationMetrics['numRemovedFiles'] AS files_removed",        "operationMetrics['numAddedFiles'] AS files_added",        "operationMetrics['numOutputRows'] AS output_rows"    ))
```

**Sample output:**

| Version | Operation          | Files removed | Files added | Output rows |
| ------- | ------------------ | ------------- | ----------- | ----------- |
| 12      | OPTIMIZE           | 20            | 2           | null        |
| 11      | WRITE              | null          | null        | 100,000     |
| 10      | WRITE              | null          | null        | 100,000     |
| 9       | WRITE              | null          | null        | 100,000     |
| ...     | WRITE              | null          | null        | 100,000     |
| 1       | Metadata operation | null          | null        | null        |
| 0       | CREATE TABLE       | null          | null        | null        |

Version numbers and operation metrics depend on the actual transactions performed.

### **What happened inside&#x20;**`_delta_log`**?**

### **Delta Lake transaction log**

**Version 11**

Before OPTIMIZE

file-01.parquet

file-02.parquet

...

file-20.parquet

20 active data files

**Version 12**

After OPTIMIZE

Remove 20 old files

Add new-file-01

Add new-file-02

2 active data files

Old files remain physically available until eligible for VACUUM cleanup.

Conceptually, the Delta transaction log records actions similar to:

```
{"remove": {"path": "old-file-01.parquet", "dataChange": false}}
{"remove": {"path": "old-file-02.parquet", "dataChange": false}}
{"add": {"path": "new-file-01.parquet", "dataChange": false}}
```

These are simplified examples of log entries.

`dataChange: false` indicates that the operation is reorganizing existing data rather than performing a logical modification of the records.

## **Cell 12: Execute OPTIMIZE again**

What happens if we execute `OPTIMIZE` on an already optimized table?

```
second_before = table_stats()display(spark.sql(f"OPTIMIZE {TABLE}"))second_after = table_stats()print("Files before:", second_before["numFiles"])print("Files after:", second_after["numFiles"])
```

**Sample output:**

```
Files before: 2
Files after: 2
```

| Metric          | Value |
| --------------- | ----- |
| numFilesAdded   | 0     |
| numFilesRemoved | 0     |

### **Explanation**

Plain bin-packing optimization is **idempotent**.

If the data has not changed and the existing files are already adequately compacted, running plain `OPTIMIZE` again does not require further compaction.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



# **5. What if we insert new records after OPTIMIZE?**

Consider an application that continues inserting order data every hour.

Illustrative incremental compaction. Previously optimized files may be retained or rewritten as appropriate.

Run this additional cell to simulate new incoming data.

```
spark.sql(f"""    INSERT INTO {TABLE}    SELECT        id,        pmod(id, 10000),        100 + pmod(id, 1000),        'PLACED',        sha2(CAST(id AS STRING), 256)    FROM range(1000000, 1100000, 1, 4)""").collect()display(    spark.sql(f"DESCRIBE DETAIL {TABLE}")    .select("numFiles", "sizeInBytes"))
```

Then execute:

```
display(spark.sql(f"OPTIMIZE {TABLE}"))
```

The total record count is now 1,100,000. Running `OPTIMIZE` again can compact eligible files created by the latest ingestion.

# **6. Does OPTIMIZE group records based on customer_id?**

**No. Plain OPTIMIZE performs file-size-based compaction, not customer-based grouping.**

Suppose there are three files:

### **Before OPTIMIZE**

**File 1**

C101

C102

C103

**File 2**

C101

C104

C105

**File 3**

C102

C103

C104

**Plain OPTIMIZE**

**One larger file (possible layout)**

C101

C102

C103

C101

C104

C105

C102

C103

C104

Customer records are not necessarily grouped together. Row ordering is not guaranteed.

If you want to improve the physical locality of records based on `customer_id`, you can consider:

```
display(spark.sql(f"""    OPTIMIZE {TABLE}    ZORDER BY (customer_id)"""))
```

Alternatively, consider Liquid Clustering for supported tables.

| Technique         | Main purpose                                         |
| ----------------- | ---------------------------------------------------- |
| OPTIMIZE          | Combine small files based on file sizes              |
| Z-ORDER           | Improve column-based data locality and data skipping |
| Liquid Clustering | Organize data using adaptable clustering keys        |
| Partitioning      | Physically divide data using partition-column values |

# **7. OPTIMIZE vs VACUUM**

These are two different operations that complement each other.

| Feature                                        | OPTIMIZE                  | VACUUM                  |
| ---------------------------------------------- | ------------------------- | ----------------------- |
| Main purpose                                   | Improve file layout       | Clean obsolete files    |
| Combines small files                           | Yes                       | No                      |
| Creates new Parquet files                      | Yes, if compaction occurs | No                      |
| Physically deletes obsolete files              | No                        | Yes, when eligible      |
| Improves file scan efficiency                  | Can improve               | Not its primary purpose |
| Reduces obsolete storage                       | Not immediately           | Yes                     |
| Can affect historical time travel availability | Not by itself             | Yes                     |

# **8. File compaction simulator**

Use the following interactive example to explain file compaction to students. Adjust the number of small files, their average size and the hypothetical target file size.

## **OPTIMIZE file compaction simulator**

Number of small files

**100**

Average small file size

**5 MiB**

Hypothetical target file size

64 MiB128 MiB256 MiB1 GiB

Total data size

# **500 MiB**

Estimated output files

# **4**

File count reduction

# **96.0%**

Average output size

# **125.0 MiB**

Before

**100 files**

After

**4 files**

This simplified simulator assumes ideal packing, no partition boundaries and unchanged compressed data size. Actual Databricks results vary.

# **9. Common issues in Databricks Free Edition**

| Problem                                   | Reason                                                      | Solution                                                   |
| ----------------------------------------- | ----------------------------------------------------------- | ---------------------------------------------------------- |
| Only one file before OPTIMIZE             | Automatic compaction or write optimization                  | Check table properties and create more incremental batches |
| OPTIMIZE removes zero files               | No eligible files for compaction                            | Inspect file sizes and table history                       |
| Spark configuration not available         | Serverless configuration restrictions                       | Use supported table-level properties                       |
| Query slower after OPTIMIZE               | Cache, startup overhead, data skipping or compute variation | Repeat queries and compare query profiles                  |
| Physical storage increases after OPTIMIZE | Old and new files coexist                                   | Allow retention period and perform VACUUM                  |
| Cannot disable predictive optimization    | Feature or permission limitations                           | Continue the lab and inspect actual file counts            |

The downloadable notebook has been checked for Python syntax, but I cannot execute it against your Databricks workspace. Its actual file counts, storage sizes and query timings will be generated when you run it.

# **10. When should OPTIMIZE be used in production?**

| Use case                       | Recommendation                                    |
| ------------------------------ | ------------------------------------------------- |
| Frequent incremental ingestion | Compact periodically or use automatic maintenance |
| Streaming pipelines            | Monitor small-file accumulation                   |
| Frequent MERGE operations      | Compact when eligible small files accumulate      |
| Large analytical tables        | Optimize based on workload and file layout        |
| Already optimized tables       | Avoid unnecessary manual optimization             |
| Unity Catalog managed tables   | Prefer predictive optimization where supported    |

## **Key points for interviews and training**

- `OPTIMIZE` solves the small-file problem in Delta Lake.
- It uses bin packing for standard file compaction.
- It changes the physical layout without changing the logical business data.
- It does not guarantee grouping records by a particular business column.
- It performs file compaction within partition boundaries for partitioned tables.
- It records file changes in the Delta transaction log.
- Plain bin-packing optimization is idempotent.
- `VACUUM`, not `OPTIMIZE`, physically removes eligible obsolete data files.

**In simple terms: OPTIMIZE reduces the number of files Spark needs to manage, not the number of records the table contains.**
