# **Z-Ordering in Databricks – Theory and Practical Notebook**

## **1. What is Z-Ordering?**

**Z-Ordering is a Delta Lake data layout optimization technique that places related records together in the same or nearby Parquet files, allowing Databricks to skip unnecessary files during query execution.**

It is particularly useful for large Delta tables where queries frequently filter data using specific columns, such as:

- Customer ID
- Product ID
- Transaction ID
- Employee ID
- Order ID
- Account ID

Z-Ordering improves query performance by reducing the amount of data scanned from storage rather than changing the logical contents of the table.

Databricks uses file-level statistics such as minimum and maximum column values to identify which files can be skipped.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **Syntax**

```
OPTIMIZE table_name
ZORDER BY (column_name);
```

For multiple columns:

```
OPTIMIZE table_name
ZORDER BY (customer_id, product_id);
```

## **2. Why do we need Z-Ordering?**

Suppose an e-commerce company has a Delta table containing millions of customer orders.

Without Z-Ordering, orders belonging to the same customer might be distributed across multiple Parquet files.

### **Before Z-Ordering**

Query: WHERE customer_id = 105

### **After Z-Ordering**

Records organized by customer_id

Before optimization

# **4 files**

After optimization

# **1 file**

Simplified illustration: 75% fewer files scanned in this example. Actual file distribution depends on the dataset and optimization settings.

## **3. How Z-Ordering works internally**

Whenever records are written into a Delta table, Delta Lake stores data in Parquet files and maintains file-level metadata in its transaction log (`_delta_log`).

Consider these file-level statistics:

| Parquet file | Min customer_id | Max customer_id | Query for ID 105 |
| ------------ | --------------- | --------------- | ---------------- |
| File 1       | 101             | 104             | Skip             |
| File 2       | 105             | 108             | Read             |
| File 3       | 109             | 120             | Skip             |
| File 4       | 121             | 150             | Skip             |

When a query searches for customer ID 105, Databricks knows from the metadata that only File 2 could contain that record.

It doesn't need to open the other three files.

This mechanism is known as **Data Skipping**.

## **4. OPTIMIZE vs Z-ORDER**

| Feature                                 | OPTIMIZE        | OPTIMIZE ZORDER BY        |
| --------------------------------------- | --------------- | ------------------------- |
| Primary purpose                         | File compaction | Data colocation           |
| Combines small files                    | Yes             | Yes, as part of rewriting |
| Organizes by selected columns           | No              | Yes                       |
| Improves file skipping by selected keys | Not explicitly  | Yes                       |
| Reduces small-file overhead             | Yes             | Yes                       |
| Changes table records                   | No              | No                        |
| Creates an index                        | No              | No                        |
| Suitable for selective queries          | Indirectly      | Yes                       |

**OPTIMIZE answers:** How can we reduce the number of small files?

**Z-ORDER answers:** How can we arrange records so that queries read fewer irrelevant files?

# **5. Practical Databricks Notebook – Z-Ordering**

We will create an e-commerce Delta table containing **5 lakh (500,000) records** and observe the physical distribution of records before and after Z-Ordering.

This notebook uses SQL and is designed for Databricks Free Edition with serverless compute. No external CSV files, Python libraries or SparkContext are required.

The logical query outputs below are calculated from the generated data. Physical file counts, sizes and execution times are illustrative because I cannot execute queries inside your Databricks workspace.

### **Practical experiment workflow**

1. Create a Delta table
2. Generate 500,000 records
3. Inspect physical Parquet files
4. Execute a customer-specific query
5. Measure potential data skipping
6. Perform Z-Ordering
7. Inspect reorganized Parquet files
8. Compare before and after results

## **Cell 1: Check the current catalog and schema**

```
%sql
SELECT
    current_catalog() AS catalog_name,
    current_schema() AS schema_name;
```

**Sample output:**

| catalog_name | schema_name |
| ------------ | ----------- |
| workspace    | default     |

If you are using your previously created catalog, you can alternatively execute:

```
%sql
USE CATALOG demo_catalog;
USE SCHEMA analytics;
```

All subsequent tables will be created inside the selected catalog and schema.

## **Cell 2: Create a Delta table**

```
%sql
CREATE OR REPLACE TABLE zorder_orders_demo (
    order_id BIGINT,
    customer_id INT,
    region_id INT,
    order_date DATE,
    amount BIGINT,
    order_description STRING
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'false',
    'delta.autoOptimize.autoCompact' = 'false',
    'delta.targetFileSize' = '8mb',
    'delta.dataSkippingStatsColumns' = 'customer_id,region_id,order_date'
);
```

**Expected output:**

```
OK
```

### **Explanation of table properties**

| Property                   | Purpose                                            |
| -------------------------- | -------------------------------------------------- |
| `optimizeWrite = false`    | Disables optimized writes at the table level       |
| `autoCompact = false`      | Disables automatic compaction at the table level   |
| `targetFileSize = 8mb`     | Requests smaller optimized files for demonstration |
| `dataSkippingStatsColumns` | Specifies columns for file-level statistics        |

We intentionally use an 8 MB target so that optimization is more likely to produce multiple files, making data skipping visible. This is a teaching configuration, not a production recommendation. Databricks treats the target file size as a best-effort setting.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



**Note:** This command replaces an existing table with the same demo name. Do not use a production table name.

## **Cell 3: Insert 500,000 records**

```
%sql
INSERT INTO zorder_orders_demo
SELECT
    id + 1 AS order_id,

    CAST(
        pmod(id, 10000) + 1 AS INT
    ) AS customer_id,

    CAST(
        pmod(FLOOR(id / 10000), 5) AS INT
    ) AS region_id,

    date_add(
        DATE '2026-01-01',
        CAST(pmod(id, 365) AS INT)
    ) AS order_date,

    100 + pmod(id, 1000) AS amount,

    concat(
        sha2(concat('A', CAST(id AS STRING)), 256),
        sha2(concat('B', CAST(id AS STRING)), 256),
        sha2(concat('C', CAST(id AS STRING)), 256),
        sha2(concat('D', CAST(id AS STRING)), 256)
    ) AS order_description

FROM range(0, 500000, 1, 16);
```

**Expected output:**

| num_affected_rows | num_inserted_rows |
| ----------------- | ----------------- |
| 500000            | 500000            |

### **Explanation**

| Function          | Purpose                                 |
| ----------------- | --------------------------------------- |
| `range()`         | Generates 500,000 records               |
| `pmod(id, 10000)` | Generates repeating customer IDs        |
| `FLOOR()`         | Helps distribute records across regions |
| `date_add()`      | Generates different order dates         |
| `sha2()`          | Generates long, varied strings          |
| `concat()`        | Combines strings into a larger payload  |

Why are we generating long strings?

If we create 500,000 records containing only a few numeric columns, Parquet compression may make the entire table very small. OPTIMIZE might then produce just one file, making data skipping difficult to demonstrate.

The description column increases the physical size of the dataset.

Total records

# **500,000**

Unique customers

# **10,000**

Orders per customer

# **50**

Regions

# **5**

## **Cell 4: Display sample records**

```
%sql
SELECT
    order_id,
    customer_id,
    region_id,
    order_date,
    amount
FROM zorder_orders_demo
ORDER BY order_id
LIMIT 10;
```

**Expected output:**

| order_id | customer_id | region_id | order_date | amount |
| -------- | ----------- | --------- | ---------- | ------ |
| 1        | 1           | 0         | 2026-01-01 | 100    |
| 2        | 2           | 0         | 2026-01-02 | 101    |
| 3        | 3           | 0         | 2026-01-03 | 102    |
| 4        | 4           | 0         | 2026-01-04 | 103    |
| 5        | 5           | 0         | 2026-01-05 | 104    |
| 6        | 6           | 0         | 2026-01-06 | 105    |
| 7        | 7           | 0         | 2026-01-07 | 106    |
| 8        | 8           | 0         | 2026-01-08 | 107    |
| 9        | 9           | 0         | 2026-01-09 | 108    |
| 10       | 10          | 0         | 2026-01-10 | 109    |

The customer IDs repeat after every 10,000 generated records, allowing orders for the same customer to be distributed across multiple files.

## **Cell 5: Verify total records and customers**

```
%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(DISTINCT region_id) AS unique_regions,
    MIN(customer_id) AS min_customer,
    MAX(customer_id) AS max_customer
FROM zorder_orders_demo;
```

**Expected output:**

| total_records | unique_customers | unique_regions | min_customer | max_customer |
| ------------- | ---------------- | -------------- | ------------ | ------------ |
| 500000        | 10000            | 5              | 1            | 10000        |

## **Cell 6: Check the table's physical details**

```
%sql
DESCRIBE DETAIL zorder_orders_demo;
```

**Sample output (selected columns):**

| Property          | Example value                        |
| ----------------- | ------------------------------------ |
| format            | delta                                |
| name              | workspace.default.zorder_orders_demo |
| numFiles          | 16                                   |
| sizeInBytes       | 75000000                             |
| partitionColumns  | []                                   |
| clusteringColumns | []                                   |

### **Explanation**

- `numFiles`: Number of active Parquet data files.
- `sizeInBytes`: Total size of active data files.
- `partitionColumns`: No partitioning is configured.
- `clusteringColumns`: No liquid clustering is configured.

Our table is intentionally unpartitioned and does not use liquid clustering.

## **Cell 7: Check data distribution across Parquet files**

This is one of the most important cells in the practical.

Databricks exposes file information through the `_metadata` hidden column.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



```
%sql
SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS total_records,
    MIN(customer_id) AS min_customer_id,
    MAX(customer_id) AS max_customer_id,
    COUNT(DISTINCT customer_id) AS distinct_customers
FROM zorder_orders_demo
GROUP BY _metadata.file_name
ORDER BY min_customer_id, file_name;
```

**Illustrative output (first five files):**

| file_name          | total_records | min_customer_id | max_customer_id | distinct_customers |
| ------------------ | ------------- | --------------- | --------------- | ------------------ |
| part-00000.parquet | 31250         | 1               | 10000           | 10000              |
| part-00001.parquet | 31250         | 1               | 10000           | 10000              |
| part-00002.parquet | 31250         | 1               | 10000           | 10000              |
| part-00003.parquet | 31250         | 1               | 10000           | 10000              |
| part-00004.parquet | 31250         | 1               | 10000           | 10000              |

Actual file names include generated identifiers and will be longer.

### **What do we observe?**

Every file in this illustrative result contains customer IDs ranging from 1 to 10,000.

If we search for customer ID 1234, all these files are potential candidates.

### **Customer ID ranges before Z-Ordering**

Illustrative distribution: every file overlaps the queried customer ID.

## **Cell 8: Execute a customer-specific query before Z-Ordering**

```
%sql
SELECT
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM zorder_orders_demo
WHERE customer_id = 1234;
```

**Expected output:**

| total_orders | total_amount |
| ------------ | ------------ |
| 50           | 16650        |

### **Explanation**

Although the table contains 500,000 records, only 50 records belong to this particular customer.

However, because the customer's records are distributed across several Parquet files, Databricks may need to access many files to find them.

This is where Z-Ordering is useful.

## **Cell 9: Identify which files contain the customer's records**

```
%sql
SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS matching_records
FROM zorder_orders_demo
WHERE customer_id = 1234
GROUP BY _metadata.file_name
ORDER BY file_name;
```

**Illustrative output:**

| file_name          | matching_records |
| ------------------ | ---------------- |
| part-00000.parquet | 4                |
| part-00001.parquet | 3                |
| part-00002.parquet | 3                |
| part-00003.parquet | 3                |
| part-00004.parquet | 4                |
| ...                | ...              |

Records belonging to one customer can exist across many different physical files.

Note that this query identifies files containing actual matching records, not all files scanned by the query engine.

## **Cell 10: Save the before-optimization statistics**

We will calculate how many files potentially need to be scanned using their minimum and maximum customer IDs.

```
%sql
CREATE OR REPLACE TABLE zorder_before_metrics
USING DELTA
AS
WITH file_stats AS (
    SELECT
        _metadata.file_name AS file_name,
        MIN(customer_id) AS min_id,
        MAX(customer_id) AS max_id
    FROM zorder_orders_demo
    GROUP BY _metadata.file_name
)
SELECT
    COUNT(*) AS total_files,

    SUM(
        CASE
            WHEN 1234 BETWEEN min_id AND max_id
            THEN 1 ELSE 0
        END
    ) AS candidate_files,

    SUM(
        CASE
            WHEN 1234 BETWEEN min_id AND max_id
            THEN 0 ELSE 1
        END
    ) AS skippable_files

FROM file_stats;
```

Display the saved metrics:

```
%sql
SELECT * FROM zorder_before_metrics;
```

**Illustrative output:**

| total_files | candidate_files | skippable_files |
| ----------- | --------------- | --------------- |
| 16          | 16              | 0               |

### **Explanation**

The query calculates:

- **Total files:** All active data files.
- **Candidate files:** Files whose customer ID range includes 1234.
- **Skippable files:** Files whose customer ID range excludes 1234.

This is a manual simulation of file-level data skipping based on actual file contents. It is not the actual query execution metric.

# **6. Perform Z-Ordering**

## **Cell 11: Execute OPTIMIZE with ZORDER BY**

```
%sql
OPTIMIZE zorder_orders_demo
ZORDER BY (customer_id);
```

**Illustrative output (selected optimization metrics):**

```
numFilesAdded: 9
numFilesRemoved: 16

filesAdded:
    min: 7900000
    max: 8700000
    totalFiles: 9

filesRemoved:
    totalFiles: 16
```

### **Explanation**

Databricks performs the following operations internally:

The original files are logically removed from the latest Delta table snapshot, and newly organized files are added.

Old files may still physically exist in storage for time travel until they become eligible for removal by `VACUUM`.

Z-Ordering does not insert, update or delete any logical records.

## **Cell 12: Check table details after Z-Ordering**

```
%sql
DESCRIBE DETAIL zorder_orders_demo;
```

**Illustrative output:**

| Property          | Before   | After    |
| ----------------- | -------- | -------- |
| numFiles          | 16       | 9        |
| sizeInBytes       | 75000000 | 74500000 |
| partitionColumns  | []       | []       |
| clusteringColumns | []       | []       |

The number of active data files may decrease because Z-Ordering also involves rewriting and consolidating files.

However, **reducing the number of files is not the primary purpose of Z-Ordering.** Its primary purpose is improving data locality.

## **Cell 13: Check file distribution after Z-Ordering**

Execute the same command that we executed before optimization.

```
%sql
SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS total_records,
    MIN(customer_id) AS min_customer_id,
    MAX(customer_id) AS max_customer_id,
    COUNT(DISTINCT customer_id) AS distinct_customers
FROM zorder_orders_demo
GROUP BY _metadata.file_name
ORDER BY min_customer_id, file_name;
```

**Illustrative output:**

| file_name | total_records | min_customer_id | max_customer_id |
| --------- | ------------- | --------------- | --------------- |
| File 1    | 55000         | 1               | 1100            |
| File 2    | 55000         | 1101            | 2200            |
| File 3    | 55000         | 2201            | 3300            |
| File 4    | 55000         | 3301            | 4400            |
| File 5    | 55000         | 4401            | 5500            |
| File 6    | 55000         | 5501            | 6600            |
| File 7    | 55000         | 6601            | 7700            |
| File 8    | 55000         | 7701            | 8800            |
| File 9    | 60000         | 8801            | 10000           |

### **What has changed?**

Earlier, each file contained a broad range of customer IDs. After Z-Ordering, files are more likely to contain narrower ranges of customer IDs.

### **Customer ID ranges after Z-Ordering**

Candidate file

Skippable files

The queried customer ID 1234 falls within the range of File 2. Therefore, in this simplified example, the other eight files can be skipped.

Actual customer ID ranges can overlap. Z-Ordering does not guarantee perfectly non-overlapping files.

## **Cell 14: Execute the same customer query again**

```
%sql
SELECT
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM zorder_orders_demo
WHERE customer_id = 1234;
```

**Expected output:**

| total_orders | total_amount |
| ------------ | ------------ |
| 50           | 16650        |

The output remains exactly the same.

What changes is the amount of work required by the query engine to retrieve the records.

## **Cell 15: Identify the files containing the customer's records**

```
%sql
SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS matching_records
FROM zorder_orders_demo
WHERE customer_id = 1234
GROUP BY _metadata.file_name;
```

**Illustrative output:**

| file_name               | matching_records |
| ----------------------- | ---------------- |
| part-00001-new\.parquet | 50               |

Before Z-Ordering, records might have been scattered across 16 files.

After Z-Ordering, they may be colocated in just one or a few files.

## **Cell 16: Calculate after-optimization statistics**

```
%sql
CREATE OR REPLACE TABLE zorder_after_metrics
USING DELTA
AS
WITH file_stats AS (
    SELECT
        _metadata.file_name AS file_name,
        MIN(customer_id) AS min_id,
        MAX(customer_id) AS max_id
    FROM zorder_orders_demo
    GROUP BY _metadata.file_name
)
SELECT
    COUNT(*) AS total_files,

    SUM(
        CASE
            WHEN 1234 BETWEEN min_id AND max_id
            THEN 1 ELSE 0
        END
    ) AS candidate_files,

    SUM(
        CASE
            WHEN 1234 BETWEEN min_id AND max_id
            THEN 0 ELSE 1
        END
    ) AS skippable_files

FROM file_stats;
```

```
%sql
SELECT * FROM zorder_after_metrics;
```

**Illustrative output:**

| total_files | candidate_files | skippable_files |
| ----------- | --------------- | --------------- |
| 9           | 1               | 8               |

## **Cell 17: Compare before and after optimization**

```
%sql
SELECT
    'Before ZORDER' AS optimization_stage,
    total_files,
    candidate_files,
    skippable_files,
    ROUND(
        100.0 * skippable_files / total_files,
        2
    ) AS skipping_percentage
FROM zorder_before_metrics

UNION ALL

SELECT
    'After ZORDER' AS optimization_stage,
    total_files,
    candidate_files,
    skippable_files,
    ROUND(
        100.0 * skippable_files / total_files,
        2
    ) AS skipping_percentage
FROM zorder_after_metrics;
```

**Illustrative output:**

| Stage         | Total files | Candidate files | Skippable files | Skipping % |
| ------------- | ----------- | --------------- | --------------- | ---------- |
| Before ZORDER | 16          | 16              | 0               | 0%         |
| After ZORDER  | 9           | 1               | 8               | 88.89%     |

### **Before vs after Z-Ordering**

Illustrative file-level comparison

Total files

Candidate files

Skippable files

05101520BeforeAfter

Reduction in candidate files

# **93.75%**

After-optimization file skipping

# **88.89%**

## **Cell 18: Check the actual query execution performance**

Run the following query:

```
%sql
SELECT *
FROM zorder_orders_demo
WHERE customer_id = 1234;
```

In Databricks, open the query profile using the link below the executed notebook cell.

Inspect the scan operator and available I/O metrics.

**Query Profile – Metrics to observe**

**Files read**

Number of data files accessed

**Files pruned**

Files eliminated before reading

**Bytes read**

Volume of data accessed from storage

**Rows returned**

Number of matching records

**Execution time**

Total query execution duration

The query profile provides actual execution information and is more reliable than simply comparing execution durations displayed on notebook cells.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



Compare the profiles of Cell 8 and Cell 14 for the same aggregate query. Cache effects, compute startup and serverless resource allocation can affect timing.

## **Cell 19: Check the Delta transaction history**

```
%sql
DESCRIBE HISTORY zorder_orders_demo;
```

**Illustrative output (selected columns):**

| version | operation    | operationParameters       |
| ------- | ------------ | ------------------------- |
| 2       | OPTIMIZE     | zOrderBy: ["customer_id"] |
| 1       | WRITE        | mode: Append              |
| 0       | CREATE TABLE | isManaged: true           |

Open the `operationMetrics` column of the OPTIMIZE operation.

You may see metrics such as:

```
numAddedFiles: 9
numRemovedFiles: 16
numAddedBytes: 74500000
numRemovedBytes: 75000000
```

These metrics help confirm that Databricks rewrote the physical files.

The operation history and version numbers may differ if additional maintenance operations have run.

## **Cell 20: Verify that no records were lost**

```
%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers,
    SUM(amount) AS total_amount
FROM zorder_orders_demo;
```

**Expected output:**

| total_records | unique_customers | total_amount |
| ------------- | ---------------- | ------------ |
| 500000        | 10000            | 299750000    |

All the original records remain available after optimization.

# **7. How does the Z-Order algorithm actually work?**

Z-Ordering is based on the concept of a **space-filling curve**, commonly associated with Morton ordering.

Suppose we want to organize data based on two dimensions:

- Customer ID
- Product ID

Traditional sorting prioritizes the first column and then the second column.

Z-Ordering combines information from multiple dimensions into a locality-preserving ordering.

### **Z-Order space-filling curve**

Simplified Morton curve illustration. Nearby two-dimensional values are generally placed near each other in the resulting one-dimensional ordering.

### **Binary representation example**

Suppose:

```
customer_id = 2 = Binary 10
product_id  = 3 = Binary 11
```

The bits from the two dimensions can be interleaved:

Customer ID

# **1**

# **0**

Product ID

# **1**

# **1**

Interleaved binary representation (product bit first)

# **1**

# **1**

# **1**

# **0**

## **1110 = 14**

By generating locality-preserving values, nearby points across multiple columns can be grouped together.

This is a simplified explanation of Morton encoding, not a literal representation of every step of Databricks' internal implementation.

# **8. Practical Example: Z-Ordering on multiple columns**

Suppose our application frequently executes queries based on both customer ID and region ID.

```
%sql
SELECT *
FROM zorder_orders_demo
WHERE customer_id = 1234
AND region_id = 2;
```

We can optimize using both columns.

## **Cell 21: Create a separate table for multi-column Z-Ordering**

```
%sql
CREATE OR REPLACE TABLE zorder_multi_demo
USING DELTA
TBLPROPERTIES (
    'delta.targetFileSize' = '8mb',
    'delta.dataSkippingStatsColumns' = 'customer_id,region_id'
)
AS
SELECT *
FROM zorder_orders_demo;
```

**Expected output:**

```
OK
```

We use a separate table to preserve the results of our single-column experiment.

## **Cell 22: Apply multi-column Z-Ordering**

```
%sql
OPTIMIZE zorder_multi_demo
ZORDER BY (customer_id, region_id);
```

**Expected output:**

Optimization metrics containing the number and sizes of data files added and removed.

The new physical layout considers both customer ID and region ID.

## **Cell 23: Query using both columns**

```
%sql
SELECT
    customer_id,
    region_id,
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM zorder_multi_demo
WHERE customer_id = 1234
AND region_id = 2
GROUP BY customer_id, region_id;
```

**Expected output:**

| customer_id | region_id | total_orders | total_amount |
| ----------- | --------- | ------------ | ------------ |
| 1234        | 2         | 10           | 3330         |

## **Cell 24: Check file-level ranges for both columns**

```
%sql
SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS total_records,
    MIN(customer_id) AS min_customer,
    MAX(customer_id) AS max_customer,
    MIN(region_id) AS min_region,
    MAX(region_id) AS max_region
FROM zorder_multi_demo
GROUP BY _metadata.file_name
ORDER BY min_customer, min_region;
```

**Illustrative output (selected files):**

| File   | Min customer | Max customer | Min region | Max region |
| ------ | ------------ | ------------ | ---------- | ---------- |
| File 1 | 1            | 2500         | 0          | 1          |
| File 2 | 1            | 2500         | 2          | 3          |
| File 3 | 2501         | 5000         | 0          | 1          |
| File 4 | 2501         | 5000         | 2          | 3          |
| File 5 | 5001         | 7500         | 0          | 2          |

For the query:

```
WHERE customer_id = 1234
AND region_id = 2
```

File 1 can be skipped because its region range does not include 2.

File 2 is a candidate because both values fall within its respective ranges.

Adding more Z-Order columns is not always beneficial. The locality improvement available for each individual column generally decreases as more dimensions are added.

# **9. Z-Ordering with partitioned tables**

Partitioning and Z-Ordering can be used together.

Suppose an e-commerce table is partitioned based on `order_date` and frequently filtered using `customer_id`.

## **Cell 25: Create a partitioned Delta table**

```
%sql
CREATE OR REPLACE TABLE zorder_partition_demo
USING DELTA
PARTITIONED BY (region_id)
TBLPROPERTIES (
    'delta.targetFileSize' = '4mb'
)
AS
SELECT *
FROM zorder_orders_demo;
```

For this practical, we partition by region ID to create only five partitions rather than hundreds of date partitions.

## **Cell 26: Optimize only one partition**

```
%sql
OPTIMIZE zorder_partition_demo
WHERE region_id = 2
ZORDER BY (customer_id);
```

**Expected result:**

Only the selected region partition is optimized.

The other four region partitions are not explicitly targeted by this command.

## **Cell 27: Query the partitioned and optimized table**

```
%sql
SELECT
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM zorder_partition_demo
WHERE region_id = 2
AND customer_id = 1234;
```

**Expected output:**

| total_orders | total_amount |
| ------------ | ------------ |
| 10           | 3330         |

Two optimization mechanisms are available here:

**Partition pruning** eliminates irrelevant region partitions.

**Data skipping** eliminates irrelevant Parquet files inside the selected partition.

# **10. Partitioning vs Z-Ordering vs Liquid Clustering**

| Feature                      | Partitioning                   | Z-Ordering                         | Liquid Clustering                 |
| ---------------------------- | ------------------------------ | ---------------------------------- | --------------------------------- |
| Physical organization        | Partition directories          | Related records in files           | Flexible clustered files          |
| Main benefit                 | Partition pruning              | Data skipping                      | Adaptive data layout              |
| High-cardinality columns     | Generally unsuitable           | Suitable                           | Suitable                          |
| Multiple columns             | Supported                      | Supported                          | Supported                         |
| Requires explicit OPTIMIZE   | Not for partitioning itself    | Yes                                | OPTIMIZE or automated maintenance |
| Change optimization keys     | Usually requires restructuring | Can change for future optimization | Flexible                          |
| Compatible with partitioning | Yes                            | Yes                                | No                                |
| Compatible with Z-Ordering   | Yes                            | Yes                                | No                                |

**Current Databricks recommendation:** Use liquid clustering for new tables. Z-Ordering remains important for understanding and maintaining existing Delta Lake implementations that do not use liquid clustering.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



# **11. Real-world use cases**

| Industry           | Table           | Suitable Z-Order columns  |
| ------------------ | --------------- | ------------------------- |
| Banking            | Transactions    | account_id                |
| E-commerce         | Orders          | customer_id, product_id   |
| Healthcare         | Patient records | patient_id                |
| Telecommunications | Call records    | subscriber_id             |
| Logistics          | Shipments       | tracking_id               |
| Cybersecurity      | Event logs      | device_id, source_ip      |
| Insurance          | Claims          | policy_id                 |
| Data warehousing   | Sales fact      | customer_key, product_key |

Column selection should depend on actual query filter patterns, not just the number of distinct values.

# **12. When should we use Z-Ordering?**

Z-Ordering is beneficial when tables are large, contain many files and are frequently queried using selective filters.

For example:

```
SELECT *
FROM transactions
WHERE account_id = 98765;
```

```
SELECT *
FROM orders
WHERE customer_id = 1234
AND product_id = 5678;
```

It is generally less beneficial for queries that scan almost the entire dataset:

```
SELECT SUM(amount)
FROM zorder_orders_demo;
```

For a full-table aggregation, the engine may still need to read relevant columns from every file. Z-Ordering cannot eliminate files if all records are required.

# **13. Important interview questions**

| Question                                                   | Answer                                                  |
| ---------------------------------------------------------- | ------------------------------------------------------- |
| Does Z-Ordering create an index?                           | No. It reorganizes physical data files.                 |
| Does it change table records?                              | No. Only the physical layout changes.                   |
| Does it create partitions?                                 | No.                                                     |
| Can we Z-Order multiple columns?                           | Yes.                                                    |
| Can one customer exist in multiple files after Z-Ordering? | Yes.                                                    |
| Does Z-Ordering guarantee sorted query output?             | No. Use `ORDER BY` for that.                            |
| Can we apply it to external Delta tables?                  | Yes, with the appropriate access and supported compute. |
| Is Z-Ordering idempotent?                                  | Not generally; it is incremental.                       |
| Does Z-Ordering involve shuffling?                         | It can require data redistribution and file rewriting.  |
| Does Z-Ordering consume compute resources?                 | Yes.                                                    |
| Does VACUUM perform Z-Ordering?                            | No.                                                     |
| Can we use Z-Ordering with liquid clustering?              | No.                                                     |
| Does Z-Ordering require column statistics?                 | Yes, for effective file-level data skipping.            |

# **14. Troubleshooting in Databricks Free Edition**

### **Problem: Only one file exists after optimization**

The dataset may be too small or highly compressed.

Check:

```
%sql
DESCRIBE DETAIL zorder_orders_demo;
```

If necessary, recreate the demo table with a larger dataset by changing the `range()` expression in Cell 3:

```
FROM range(0, 2000000, 1, 32);
```

This generates 20 lakh records. Expected row counts and aggregates in the earlier examples will increase accordingly.

Free Edition has limited compute resources and usage quotas, so start with the smaller example.

### **Problem: Statistics are missing for Z-Order columns**

```
%sql
ALTER TABLE zorder_orders_demo
SET TBLPROPERTIES (
    'delta.dataSkippingStatsColumns' =
    'customer_id,region_id,order_date'
);
```

Recompute existing Delta file statistics:

```
%sql
ANALYZE TABLE zorder_orders_demo
COMPUTE DELTA STATISTICS;
```

Then execute:

```
%sql
OPTIMIZE zorder_orders_demo
ZORDER BY (customer_id);
```

### **Problem: Z-Ordering is not supported on a clustered table**

Check:

```
%sql
DESCRIBE DETAIL zorder_orders_demo;
```

If liquid clustering is configured, create a separate non-liquid-clustered Delta table for this exercise.

### **Problem: Query performance does not improve**

Possible reasons include a small dataset, low-selectivity filters, only one physical data file, existing good data locality, overlapping file ranges, missing statistics or query caching.

Compare actual file pruning metrics instead of relying exclusively on execution time.

# **15. Optional: Clean up the practical tables**

Execute these commands only after completing your experiment.

```
%sql
DROP TABLE IF EXISTS zorder_orders_demo;
DROP TABLE IF EXISTS zorder_before_metrics;
DROP TABLE IF EXISTS zorder_after_metrics;
DROP TABLE IF EXISTS zorder_multi_demo;
DROP TABLE IF EXISTS zorder_partition_demo;
```

# **16. Final summary**

**OPTIMIZE**

Combines small files into larger files.

**Z-ORDER**

Organizes related records into nearby files to improve data skipping.

**VACUUM**

Physically removes eligible obsolete data files.

The most important practical observation is to compare the minimum and maximum customer IDs of each Parquet file before and after Z-Ordering. That gives you a visible understanding of how Databricks organizes data and avoids unnecessary file reads.

### **Official documentation**

- [Databricks – Data Skipping and Z-Ordering](https://docs.databricks.com/aws/en/tables/data-skipping?utm_source=chatgpt.com)
- [Databricks – OPTIMIZE SQL command](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize?utm_source=chatgpt.com)
- [Databricks – Control data file sizes](https://docs.databricks.com/aws/en/tables/tune-file-size?utm_source=chatgpt.com)
- [Databricks – Query Profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile?utm_source=chatgpt.com)
- [Databricks – Liquid Clustering](https://docs.databricks.com/aws/en/tables/clustering?utm_source=chatgpt.com)
