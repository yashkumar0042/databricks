# **Liquid Clustering in Databricks – Complete Guide**

Liquid Clustering is a data layout optimization technique in Delta Lake that improves query performance by intelligently organizing related records into data files based on selected clustering columns.

It is designed to overcome the limitations of **traditional partitioning and Z-Ordering**, particularly for large tables where data volumes, data distribution and query patterns change over time.

In these notes, we will cover the architecture, internal working, clustering algorithms, practical use cases, comparisons and ready-to-execute Databricks notebook examples with expected outputs.

## **1. Why do we need Liquid Clustering?**

Consider an Amazon e-commerce application that generates millions of orders every day.

An orders table contains:

| order_id | customer_id | product  | region | order_date | amount |
| -------- | ----------- | -------- | ------ | ---------- | ------ |
| 1001     | 105         | Laptop   | India  | 2026-11-01 | 65000  |
| 1002     | 108         | Mobile   | USA    | 2026-11-02 | 25000  |
| 1003     | 105         | Monitor  | India  | 2026-11-03 | 15000  |
| 1004     | 109         | Keyboard | UK     | 2026-11-04 | 2000   |
| 1005     | 105         | Mouse    | India  | 2026-11-05 | 1500   |

Suppose the business frequently executes the following query:

```
SELECT *
FROM orders
WHERE customer_id = 105;
```

Without an optimized data layout, records belonging to customer 105 could be distributed across hundreds of Parquet files.

### **Without clustering**

### **With Liquid Clustering on customer_id**

Illustrative physical file layout. Actual file boundaries depend on the clustering algorithm and data size.

The benefits are:

- Fewer files scanned during query execution.
- Reduced disk and network I/O.
- Better data skipping.
- Faster selective queries.
- More flexible data organization.
- Reduced need for manual partition management.

## **2. Liquid Clustering architecture**

Liquid Clustering operates at the physical storage layer of Delta Lake. It does not change the logical schema, values or business meaning of a table.

Conceptual architecture of a Liquid Clustered Delta Lake table.

### **Major architectural components**

| Component               | Responsibility                                                        |
| ----------------------- | --------------------------------------------------------------------- |
| Spark Engine            | Processes incoming data                                               |
| Clustering keys         | Define the columns used to organize records                           |
| Clustering engine       | Determines which data files need reorganization                       |
| Parquet files           | Store actual business data                                            |
| Delta transaction log   | Maintains file statistics, table metadata and transaction information |
| OPTIMIZE                | Triggers physical file optimization and clustering                    |
| Predictive optimization | Automates supported table maintenance operations                      |
| Query engine            | Uses file statistics to avoid unnecessary reads                       |

Liquid Clustering remains part of the Delta Lake architecture and continues to support Delta transactions, versioning and other table capabilities.

## **3. How does Liquid Clustering internally work?**

### **Step 1: Define the clustering columns**

```
CREATE TABLE orders (
    order_id BIGINT,
    customer_id BIGINT,
    region STRING,
    order_date DATE,
    amount DOUBLE
)
USING DELTA
CLUSTER BY (customer_id);
```

Here, `customer_id` becomes the clustering key.

Databricks attempts to physically colocate records with similar customer IDs.

### **Step 2: Data ingestion**

Data is inserted through operations such as:

```
INSERT INTO orders VALUES
(1001, 105, 'India', '2026-12-01', 5000),
(1002, 108, 'USA', '2026-12-01', 7000),
(1003, 105, 'India', '2026-12-02', 3000);
```

Depending on the operation and volume of incoming data, clustering can occur during writing or during subsequent optimization.

### **Step 3: Execute optimization**

```
OPTIMIZE orders;
```

Databricks identifies files requiring optimization, reorganizes relevant records and writes new Parquet files.

### **Step 4: Update the transaction log**

The Delta transaction log records information about the newly created files and files removed from the active table snapshot.

The old files may remain physically present until eligible for removal through `VACUUM`.

### **Step 5: Data skipping during query execution**

Consider the following conceptual file-level metadata:

| File   | Minimum customer_id | Maximum customer_id |
| ------ | ------------------- | ------------------- |
| File 1 | 1                   | 100                 |
| File 2 | 101                 | 200                 |
| File 3 | 201                 | 300                 |
| File 4 | 301                 | 400                 |
| File 5 | 401                 | 500                 |

Now execute:

```
SELECT *
FROM orders
WHERE customer_id = 105;
```

Files scanned

# **1 / 5**

Files skipped

# **80%**

Illustrative example, not an actual benchmark.

The query engine determines that only File 2 can contain customer 105.

This mechanism is called **data skipping**. Delta Lake uses statistics such as minimum values, maximum values, null counts and record counts to make these decisions.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **4. Does Liquid Clustering combine all orders of a customer into one file?**

**No. Liquid Clustering does not guarantee one file per customer.**

Suppose Amazon has the following customers:

| Customer ID | Total orders |
| ----------- | ------------ |
| 101         | 100          |
| 102         | 40           |
| 103         | 10           |
| 104         | 200          |
| 105         | 500          |

Liquid Clustering considers the clustering key, data distribution and physical file sizing rather than creating a dedicated file for each customer.

### **Example of clustered file distribution**

**File 1**

150 orders

101

102

**File 2**

200 orders

104

**File 3**

250 orders

105

**File 4**

250 orders

105

Customer 101

Customer 102

Customer 103

Customer 104

Customer 105

Hypothetical distribution assuming approximately 250 equally sized records per target file. Actual clustering works with data sizes, not a fixed number of rows.

Observe that:

- Customers 101, 102 and 103 can share the same file.
- Customer 104 can occupy another file.
- Customer 105 can be distributed across multiple files.
- Databricks attempts to minimize unnecessary overlap of clustering key ranges between files.

When querying customer 105, the engine may need to read File 3 and File 4, but not File 1 and File 2.

This is also why Liquid Clustering is suitable for high-cardinality columns such as `customer_id`, `transaction_id` and `device_id`.

## **5. Liquid Clustering vs Traditional Partitioning vs Z-Ordering**

### **Traditional partitioning**

Fixed directory-based boundaries. Each partition contains records for a particular partition value.

### **Z-Ordering**

Related column values are colocated by explicitly running OPTIMIZE ZORDER BY.

### **Liquid Clustering**

Flexible file layout with incremental maintenance and changeable clustering keys.

### **Detailed comparison**

| Feature                          | Partitioning                  | Z-Ordering                 | Liquid Clustering                   |
| -------------------------------- | ----------------------------- | -------------------------- | ----------------------------------- |
| Storage organization             | Fixed partitions              | Colocated records in files | Flexible clustered files            |
| SQL syntax                       | `PARTITIONED BY`              | `ZORDER BY`                | `CLUSTER BY`                        |
| Primary purpose                  | Partition pruning             | Data skipping              | Data skipping and adaptive layout   |
| High cardinality                 | Often unsuitable              | Suitable                   | Suitable                            |
| Key selection                    | Manual                        | Manual                     | Manual or automatic                 |
| Changing keys                    | Usually requires migration    | Reapply Z-Ordering         | ALTER TABLE                         |
| Maintenance                      | Partition and file management | Repeated Z-Ordering        | Incremental clustering              |
| Data skew handling               | Can create uneven partitions  | Improved locality          | Designed to better accommodate skew |
| Fixed directory structure        | Yes                           | Not required               | No                                  |
| Automatic key selection          | No                            | No                         | Supported                           |
| Recommended for new Delta tables | Generally not                 | Generally not              | Yes                                 |

Liquid Clustering is an alternative to partitioning and Z-Ordering, not an additional optimization to apply on top of both.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on Google Cloud+2



## **6. Normal OPTIMIZE vs Z-ORDER vs Liquid Clustering**

### **Normal OPTIMIZE**

```
OPTIMIZE orders;
```

On a nonclustered table, its primary responsibility is file compaction.

It combines smaller files into appropriately sized larger files.

### **Z-Ordering**

```
OPTIMIZE orders
ZORDER BY (customer_id);
```

Performs file optimization while improving locality based on the specified columns.

### **Liquid Clustering**

```
ALTER TABLE orders
CLUSTER BY (customer_id);

OPTIMIZE orders;
```

Establishes clustering keys at the table level. Future optimization operations use those keys to maintain the physical data layout.

On a Liquid Clustered table, `OPTIMIZE` performs clustering-aware file optimization. You do not specify `ZORDER BY` separately.

# **7. Ready-to-execute Databricks notebook**

In this practical exercise, we will create an e-commerce Delta table containing **1 million orders**, examine its physical file distribution, enable Liquid Clustering and compare the results.

The notebook primarily uses SQL and Python DataFrame APIs to accommodate serverless compute and Databricks Free Edition environments.

## **Cell 1 – Check the current catalog and schema**

```
%sql

SELECT
    current_catalog() AS catalog_name,
    current_schema() AS schema_name;
```

**Example output:**

| catalog_name | schema_name |
| ------------ | ----------- |
| workspace    | default     |

Use a catalog and schema in which you have permission to create managed tables.

## **Cell 2 – Create an unclustered Delta table**

```
%sql

CREATE OR REPLACE TABLE liquid_orders_demo (
    order_id BIGINT,
    customer_id BIGINT,
    product_id BIGINT,
    region STRING,
    order_date DATE,
    amount DOUBLE,
    order_details STRING
)
USING DELTA
TBLPROPERTIES (
    'delta.targetFileSize' = '32mb',
    'delta.dataSkippingStatsColumns' =
        'customer_id,product_id,region,order_date'
);
```

**Expected output:** Table created successfully.

The table is initially created without any clustering keys.

The smaller target file size is intentional for classroom demonstration. It helps make physical data distribution easier to observe. Production tables generally use larger target sizes or automatic file sizing.

## **Cell 3 – Insert 1 million records**

```
%pythonfor batch in range(4):    start_id = batch * 250000    end_id = (batch + 1) * 250000    spark.sql(f"""        INSERT INTO liquid_orders_demo        SELECT            id AS order_id,            pmod(id, 1000) + 1 AS customer_id,            pmod(id, 500) + 1 AS product_id,            CASE pmod(id, 4)                WHEN 0 THEN 'India'                WHEN 1 THEN 'USA'                WHEN 2 THEN 'UK'                ELSE 'Germany'            END AS region,            date_add(                DATE '2026-01-01',                CAST(pmod(id, 365) AS INT)            ) AS order_date,            CAST(                100 + pmod(id, 50000)
```

**Expected output:**

```
Batch 1 inserted
Batch 2 inserted
Batch 3 inserted
Batch 4 inserted
```

### **Why insert data in multiple batches?**

It simulates a real-world ETL pipeline in which data arrives periodically.

The additional `order_details` column increases the physical size of the dataset, making file optimization easier to demonstrate.

## **Cell 4 – Validate the data**

```
%sql

SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT customer_id) AS total_customers,
    MIN(customer_id) AS min_customer,
    MAX(customer_id) AS max_customer
FROM liquid_orders_demo;
```

**Expected output:**

| total_orders | total_customers | min_customer | max_customer |
| ------------ | --------------- | ------------ | ------------ |
| 1000000      | 1000            | 1            | 1000         |

Each customer has exactly 1,000 orders.

## **Cell 5 – Check table-level physical information**

```
%sql

DESCRIBE DETAIL liquid_orders_demo;
```

Important output columns:

| Column            | Description                 |
| ----------------- | --------------------------- |
| format            | Delta                       |
| location          | Physical table storage path |
| numFiles          | Number of active data files |
| sizeInBytes       | Total active data size      |
| partitionColumns  | Partitioning columns        |
| clusteringColumns | Clustering keys             |
| tableFeatures     | Enabled Delta features      |

Initially, the relevant output should resemble:

| Property          | Expected result       |
| ----------------- | --------------------- |
| format            | delta                 |
| partitionColumns  | []                    |
| clusteringColumns | []                    |
| numFiles          | Environment dependent |

## **Cell 6 – Examine physical file distribution before clustering**

```
%sql

SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers,
    MIN(customer_id) AS min_customer_id,
    MAX(customer_id) AS max_customer_id
FROM liquid_orders_demo
GROUP BY _metadata.file_name
ORDER BY min_customer_id;
```

**Illustrative output:**

| file_name        | total_records | unique_customers | min_customer_id | max_customer_id |
| ---------------- | ------------- | ---------------- | --------------- | --------------- |
| part-001.parquet | 125000        | 1000             | 1               | 1000            |
| part-002.parquet | 125000        | 1000             | 1               | 1000            |
| part-003.parquet | 125000        | 1000             | 1               | 1000            |
| part-004.parquet | 125000        | 1000             | 1               | 1000            |
| ...              | ...           | ...              | ...             | ...             |

### **What does this output signify?**

Customer IDs are distributed across multiple files.

Many files have overlapping customer ID ranges. This prevents effective file skipping for selective customer queries.

## **Cell 7 – Find files containing customer 105**

```
%sql

SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS customer_orders
FROM liquid_orders_demo
WHERE customer_id = 105
GROUP BY _metadata.file_name
ORDER BY customer_orders DESC;
```

**Illustrative output:**

| file_name        | customer_orders |
| ---------------- | --------------- |
| part-001.parquet | 125             |
| part-002.parquet | 125             |
| part-003.parquet | 125             |
| part-004.parquet | 125             |
| part-005.parquet | 125             |
| part-006.parquet | 125             |
| part-007.parquet | 125             |
| part-008.parquet | 125             |

Customer 105 has 1,000 orders distributed across eight files in this hypothetical result.

## **Cell 8 – Record query performance before clustering**

```
%sql

SELECT
    customer_id,
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM liquid_orders_demo
WHERE customer_id = 105
GROUP BY customer_id;
```

**Expected output:**

| customer_id | total_orders | total_amount |
| ----------- | ------------ | ------------ |
| 105         | 1000         | 24704000.0   |

Open the query profile or available execution details and record the number of files read, bytes scanned and execution duration.

## **Cell 9 – Enable Liquid Clustering**

```
%sql

ALTER TABLE liquid_orders_demo
CLUSTER BY (customer_id);
```

**Expected output:** Command executed successfully.

Important: this command establishes the clustering configuration. It does not immediately reorganize all existing Parquet files.

## **Cell 10 – Verify the clustering configuration**

```
%sql

DESCRIBE DETAIL liquid_orders_demo;
```

**Expected output:**

| Property          | Value           |
| ----------------- | --------------- |
| format            | delta           |
| partitionColumns  | []              |
| clusteringColumns | ["customer_id"] |

## **Cell 11 – Perform Liquid Clustering**

```
%sql

OPTIMIZE liquid_orders_demo;
```

Alternatively, where `OPTIMIZE FULL` is supported:

```
%sql

OPTIMIZE liquid_orders_demo FULL;
```

The operation may return metrics related to:

| Metric          | Meaning                                |
| --------------- | -------------------------------------- |
| numFilesAdded   | New optimized files                    |
| numFilesRemoved | Files removed from the active snapshot |
| filesAdded      | Size statistics of new files           |
| filesRemoved    | Size statistics of replaced files      |

The exact metric values depend on compute, file sizing and the existing layout.

## **Cell 12 – Examine the file distribution after clustering**

```
%sql

SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers,
    MIN(customer_id) AS min_customer_id,
    MAX(customer_id) AS max_customer_id
FROM liquid_orders_demo
GROUP BY _metadata.file_name
ORDER BY min_customer_id;
```

**Illustrative output:**

| file_name             | total_records | min_customer_id | max_customer_id |
| --------------------- | ------------- | --------------- | --------------- |
| clustered-001.parquet | 125000        | 1               | 125             |
| clustered-002.parquet | 125000        | 126             | 250             |
| clustered-003.parquet | 125000        | 251             | 375             |
| clustered-004.parquet | 125000        | 376             | 500             |
| clustered-005.parquet | 125000        | 501             | 625             |
| clustered-006.parquet | 125000        | 626             | 750             |
| clustered-007.parquet | 125000        | 751             | 875             |
| clustered-008.parquet | 125000        | 876             | 1000            |

The file-level customer ID ranges can become narrower, improving data skipping.

## **Cell 13 – Find customer 105 again**

```
%sql

SELECT
    _metadata.file_name AS file_name,
    COUNT(*) AS customer_orders
FROM liquid_orders_demo
WHERE customer_id = 105
GROUP BY _metadata.file_name;
```

**Possible output:**

| file_name             | customer_orders |
| --------------------- | --------------- |
| clustered-001.parquet | 1000            |

All orders for customer 105 may now be colocated in one file.

However, this is not guaranteed. A customer could occupy multiple files depending on data volume and clustering boundaries.

## **Cell 14 – Verify query results after clustering**

```
%sql

SELECT
    customer_id,
    COUNT(*) AS total_orders,
    SUM(amount) AS total_amount
FROM liquid_orders_demo
WHERE customer_id = 105
GROUP BY customer_id;
```

**Expected output:**

| customer_id | total_orders | total_amount |
| ----------- | ------------ | ------------ |
| 105         | 1000         | 24704000.0   |

Notice that the business result has not changed. Only the physical storage layout has changed.

### **Before and after comparison**

### **Illustrative files containing customer 105**

Before

8 files

After

1

Potential file reduction

# **87.5%**

Customer orders

# **1,000**

Unchanged

Simulated example. Files containing matching rows are not necessarily identical to the files physically scanned. Use query execution metrics to confirm actual data skipping.

## **Cell 15 – Examine transaction history**

```
%pythonfrom pyspark.sql import functions as Fhistory_df = spark.sql("""    DESCRIBE HISTORY liquid_orders_demo""")display(    history_df.select(        "version",        "timestamp",        "operation",        "operationParameters",        F.col("operationMetrics")["numAddedFiles"]            .alias("files_added"),        F.col("operationMetrics")["numRemovedFiles"]            .alias("files_removed")    ))
```

The output shows write transactions, clustering configuration changes and optimization history.

This information is particularly useful for auditing physical data layout changes.

# **8. Incremental clustering**

Incremental clustering is one of the most important advantages of Liquid Clustering.

Suppose you have a 1 TB table that has already been clustered, and an ETL pipeline inserts another 10 GB of data.

The objective is to incorporate the incoming data without unnecessarily rewriting the entire 1 TB table.

Incremental optimization reduces unnecessary write amplification and maintenance overhead. It may rewrite some existing clustered data when needed to accommodate new records.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://www.databricks.com\&sz=32)

Databricks Blog+1



### **Practical notebook example**

#### **Cell 16 – Insert another 100,000 records**

```
%sql

INSERT INTO liquid_orders_demo

SELECT
    id AS order_id,

    pmod(id, 1000) + 1 AS customer_id,

    pmod(id, 500) + 1 AS product_id,

    'India' AS region,

    DATE '2026-12-02' AS order_date,

    CAST(500 + pmod(id, 10000) AS DOUBLE) AS amount,

    sha2(CAST(id AS STRING), 256) AS order_details

FROM range(1000000, 1100000);
```

#### **Cell 17 – Verify the total count**

```
%sql

SELECT COUNT(*) AS total_orders
FROM liquid_orders_demo;
```

**Expected output:**

| total_orders |
| ------------ |
| 1100000      |

#### **Cell 18 – Run incremental optimization**

```
%sql

OPTIMIZE liquid_orders_demo;
```

Databricks identifies data that needs further clustering and performs the necessary physical reorganization.

#### **Cell 19 – Check customer 105**

```
%sql

SELECT
    customer_id,
    COUNT(*) AS total_orders
FROM liquid_orders_demo
WHERE customer_id = 105
GROUP BY customer_id;
```

**Expected output:**

| customer_id | total_orders |
| ----------- | ------------ |
| 105         | 1100         |

The customer previously had 1,000 orders and now has another 100 orders.

# **9. Multiple-column Liquid Clustering**

Liquid Clustering supports up to four clustering keys.

Suppose the most frequently executed queries filter on both the customer and order date.

```
SELECT *
FROM orders
WHERE customer_id = 105
AND order_date = '2026-12-01';
```

You can define multiple clustering columns:

```
CREATE TABLE multi_cluster_orders (
    order_id BIGINT,
    customer_id BIGINT,
    order_date DATE,
    region STRING,
    amount DOUBLE
)
USING DELTA
CLUSTER BY (customer_id, order_date);
```

### **Multi-dimensional clustering**

Conceptual two-dimensional data locality. Records are organized using both customer ID and date instead of a fixed partition hierarchy.

### **Internal algorithm perspective**

Multi-dimensional clustering aims to preserve locality across multiple dimensions.

Space-filling curves, including Z-order and Hilbert-style curves, are useful algorithmic concepts for understanding how multi-dimensional records can be mapped into a physical sequence.

However, Liquid Clustering should not be treated simply as a sorting algorithm. Its important capabilities include file selection, incremental maintenance, metadata management and flexible clustering configuration.

### **Should we use four clustering columns every time?**

No. Adding more dimensions can reduce clustering effectiveness for queries that filter on only one column, especially for smaller tables.

For most applications, start with one or two frequently filtered columns and evaluate performance.

# **10. Changing clustering keys dynamically**

This feature makes Liquid Clustering particularly useful in production.

Suppose the original business requirement was customer-based reporting:

```
ALTER TABLE liquid_orders_demo
CLUSTER BY (customer_id);
```

After six months, the business starts generating more region-based and date-based reports.

Instead of recreating the entire table, change its configuration:

```
%sql

ALTER TABLE liquid_orders_demo
CLUSTER BY (region, order_date);
```

Verify the configuration:

```
%sql

DESCRIBE DETAIL liquid_orders_demo;
```

**Expected clusteringColumns:**

```
["region", "order_date"]
```

To reorganize existing data according to the new keys:

```
%sql

OPTIMIZE liquid_orders_demo FULL;
```

Initial configuration

**customer_id**

New configuration

**region, order_date**

**OPTIMIZE FULL**

Reorganize existing data under the current keys

Changing clustering keys is a metadata operation initially. Existing data is not immediately rewritten.

`OPTIMIZE FULL`, available starting with Databricks Runtime 16.0, can be used when a full reclustering of existing data is required.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on Google Cloud+1



# **11. Automatic Liquid Clustering**

With standard Liquid Clustering, the data engineer selects the clustering keys.

With Automatic Liquid Clustering, Databricks can select keys based on historical query workloads and the expected benefit of reorganizing data.

### **Syntax**

```
CREATE TABLE auto_cluster_orders (
    order_id BIGINT,
    customer_id BIGINT,
    order_date DATE,
    region STRING,
    amount DOUBLE
)
USING DELTA
CLUSTER BY AUTO;
```

For an existing eligible table:

```
ALTER TABLE liquid_orders_demo
CLUSTER BY AUTO;
```

### **Automatic Liquid Clustering architecture**

Automatic Liquid Clustering requires an eligible Unity Catalog managed table with predictive optimization enabled. Key selection runs asynchronously and may decide not to select any keys if the table is small or the expected performance improvement does not justify the maintenance cost.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://www.databricks.com\&sz=32)

Databricks Blog+1



### **Manual vs Automatic Liquid Clustering**

| Feature                  | Manual                | Automatic                        |
| ------------------------ | --------------------- | -------------------------------- |
| Syntax                   | `CLUSTER BY (column)` | `CLUSTER BY AUTO`                |
| Key selection            | Data engineer         | Databricks                       |
| Adapts to query workload | Manual changes        | Automatic                        |
| Maintenance automation   | Optional              | Predictive optimization required |
| Best suited for          | Known access patterns | Evolving workloads               |

# **12. Does Liquid Clustering happen during INSERT?**

Yes, it can. But not every insertion automatically triggers clustering.

Databricks documents the following size thresholds for eligible clustering-on-write operations.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



| Number of keys | Unity Catalog managed tables | Other Delta tables |
| -------------- | ---------------------------- | ------------------ |
| 1              | 64 MB                        | 256 MB             |
| 2              | 256 MB                       | 1 GB               |
| 3              | 512 MB                       | 2 GB               |
| 4              | 1 GB                         | 4 GB               |

For example, if a Unity Catalog managed table has one clustering key and receives a small 10 MB batch, it might not trigger clustering during that write.

A later `OPTIMIZE` operation can reorganize the accumulated data.

This is why defining `CLUSTER BY` alone does not guarantee every incoming record will immediately be placed in an optimally clustered file.

# **13. How to select the best clustering keys**

Choosing the correct clustering columns is important.

| Column         | Cardinality | Suitability                                         |
| -------------- | ----------- | --------------------------------------------------- |
| customer_id    | High        | Excellent when frequently filtered                  |
| transaction_id | Very high   | Good for transaction lookups                        |
| order_date     | Medium      | Good for time-based reporting                       |
| device_id      | High        | Good for IoT applications                           |
| country        | Low         | Useful for geographic reporting                     |
| gender         | Low         | Usually weak as a standalone key                    |
| amount         | High        | Useful if frequently range-filtered                 |
| description    | High        | Usually unsuitable unless query patterns justify it |

### **Example: E-commerce query workload**

0%20%40%60%80%customer_idorder_dateregionproduct_idamount

For this hypothetical workload, the appropriate starting configuration would be:

```
CLUSTER BY (customer_id, order_date)
```

The primary consideration should be actual query predicates rather than simply selecting columns with the highest cardinality.

# **14. Advanced Liquid Clustering features**

## **14.1 Remove clustering keys**

```
ALTER TABLE liquid_orders_demo
CLUSTER BY NONE;
```

This removes the configured clustering keys for future clustering operations.

It does not automatically undo the existing physical layout or restore the previous Delta protocol version.

## **14.2 Enable clustering using PySpark**

```
%pythonfrom pyspark.sql import functions as Fdf = spark.range(100000).withColumn(    "customer_id",    F.pmod(F.col("id"), F.lit(1000)))(    df.write    .format("delta")    .mode("overwrite")    .clusterBy("customer_id")    .saveAsTable("pyspark_liquid_demo"))
```

The DataFrame writer must support the clustering API. If your serverless environment does not expose it, use the SQL `CLUSTER BY` syntax instead.

## **14.3 Hierarchical Liquid Clustering**

Standard multi-column clustering does not treat the order of the supplied keys as a traditional partition hierarchy.

Databricks Runtime 17.1 and above supports hierarchical clustering, which lets you prioritize selected columns.

```
CREATE TABLE hierarchical_orders (
    order_date DATE,
    region STRING,
    customer_id BIGINT,
    amount DOUBLE
)
USING DELTA
CLUSTER BY (order_date, region, customer_id)
TBLPROPERTIES (
    'delta.liquid.hierarchicalClusteringColumns'
        = 'order_date,region'
);
```

In this example, `order_date` is prioritized first, followed by `region`. The customer ID remains a standard clustering key.

## **14.4 Partial reclustering**

Databricks Runtime 18.1 and above supports targeted reclustering using a predicate.

```
OPTIMIZE liquid_orders_demo
FULL WHERE order_date >= '2026-11-01';
```

The operation considers files whose value ranges overlap the specified predicate.

This can be useful when only a particular portion of a large table requires reclustering.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **14.5 Convert an existing partitioned table**

In Databricks Runtime 18.1 and above, eligible partitioned Delta tables can be converted using:

```
ALTER TABLE partitioned_orders
REPLACE PARTITIONED BY
WITH CLUSTER BY (customer_id, order_date);
```

For earlier runtimes, an alternative is to create a new unpartitioned clustered table using CTAS:

```
CREATE TABLE new_clustered_orders
USING DELTA
CLUSTER BY (customer_id, order_date)
AS
SELECT *
FROM partitioned_orders;
```

When using CTAS in production, validate permissions, constraints, table properties and downstream dependencies before replacing the original table.

# **15. Real-world use cases**

| Industry      | Table           | Recommended candidate keys   | Purpose                |
| ------------- | --------------- | ---------------------------- | ---------------------- |
| E-commerce    | Customer orders | customer_id, order_date      | Order history          |
| Banking       | Transactions    | account_id, transaction_date | Account statements     |
| Healthcare    | Patient records | patient_id, visit_date       | Patient history        |
| Telecom       | Call records    | subscriber_id, call_date     | Usage analysis         |
| IoT           | Device events   | device_id, event_time        | Device monitoring      |
| Logistics     | Shipment events | shipment_id, event_date      | Shipment tracking      |
| Cybersecurity | Security logs   | source_ip, event_time        | Incident investigation |
| Advertising   | Clickstream     | campaign_id, event_date      | Campaign analysis      |

## **Medallion architecture use case**

Different layers of the Medallion architecture can use different clustering strategies because their access patterns are different.

# **16. Interactive performance demonstration**

The following simulation can be used during a training session to explain why reducing file scans improves performance.

### **Liquid Clustering scan simulator**

Total Parquet files

### **1,000**

Average file size

### **128 MB**

Files scanned before clustering

**80%**

Files scanned after clustering

**5%**

Before clustering

800 files · 100.00 GB

After clustering

50 files · 6.25 GB

Estimated scan reduction

# **93.8%**

Data reads avoided

# **93.75 GB**

Files no longer scanned

# **750**

Scan-volume improvement

# **16.0x**

Assumes equally sized files and full-file reads. Actual execution time also depends on caching, compute, column pruning, compression and query complexity.

# **17. Advantages and limitations**

### **Advantages**

| Advantage                  | Description                                       |
| -------------------------- | ------------------------------------------------- |
| Improved query performance | Reduces unnecessary file scans                    |
| Flexible clustering        | Keys can evolve with business requirements        |
| Incremental maintenance    | Avoids unnecessary full-table rewrites            |
| High-cardinality support   | Suitable for customer and transaction identifiers |
| Data skew management       | Avoids rigid partition boundaries                 |
| Reduced administration     | Less manual partition maintenance                 |
| Automation                 | Supports workload-driven key selection            |
| Cost optimization          | Can reduce query I/O and compute consumption      |

### **Limitations**

| Limitation                   | Explanation                                                         |
| ---------------------------- | ------------------------------------------------------------------- |
| Compatibility                | Older Delta clients may not support the enabled table features      |
| Optimization cost            | Rewriting files consumes compute resources                          |
| Small tables                 | May not contain enough files to demonstrate meaningful improvements |
| Maximum keys                 | Supports up to four clustering keys                                 |
| Partitioning                 | Cannot coexist with traditional table partitioning                  |
| Z-Ordering                   | Cannot coexist with Z-Ordering                                      |
| No guaranteed global sorting | Query result ordering still requires `ORDER BY`                     |
| No dedicated customer file   | Does not guarantee one key value per file                           |
| Automatic clustering         | Requires eligible table and platform configuration                  |
| Full reclustering            | Can be expensive for large tables                                   |

# **18. Frequently asked interview questions**

| Question                                         | Answer                                                                                     |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------ |
| What is Liquid Clustering?                       | Flexible physical data layout optimization in Delta Lake.                                  |
| Does it create partition directories?            | No, not based on clustering keys.                                                          |
| Does it replace Z-Ordering?                      | Yes, it is the recommended alternative for new Delta tables.                               |
| Can clustering keys be changed?                  | Yes, using `ALTER TABLE CLUSTER BY`.                                                       |
| Does changing the key immediately rewrite data?  | No. Physical reorganization requires clustering operations.                                |
| Is it suitable for high cardinality?             | Yes.                                                                                       |
| Does it maintain an index like Oracle?           | No. It primarily improves file-level locality and data skipping.                           |
| Does it modify business data?                    | No. It changes physical file organization.                                                 |
| Can we combine it with Z-Ordering?               | No.                                                                                        |
| Does it eliminate OPTIMIZE?                      | No. OPTIMIZE remains part of clustering maintenance.                                       |
| Does it solve Spark join skew?                   | Not directly. Storage layout optimization and execution-stage skew are different problems. |
| Does it guarantee one file per customer?         | No.                                                                                        |
| Does Liquid Clustering work on multiple columns? | Yes, up to four keys.                                                                      |
| Does it automatically sort query results?        | No. Use `ORDER BY`.                                                                        |
| What is Automatic Liquid Clustering?             | Workload-driven selection and maintenance of clustering keys.                              |

# **19. Important commands cheat sheet**

| Operation              | Command                                                     |
| ---------------------- | ----------------------------------------------------------- |
| Create clustered table | `CREATE TABLE t (...) USING DELTA CLUSTER BY (customer_id)` |
| Enable clustering      | `ALTER TABLE t CLUSTER BY (customer_id)`                    |
| Multiple keys          | `ALTER TABLE t CLUSTER BY (customer_id, order_date)`        |
| Trigger clustering     | `OPTIMIZE t`                                                |
| Force reclustering     | `OPTIMIZE t FULL`                                           |
| Automatic clustering   | `ALTER TABLE t CLUSTER BY AUTO`                             |
| Remove clustering keys | `ALTER TABLE t CLUSTER BY NONE`                             |
| Check configuration    | `DESCRIBE DETAIL t`                                         |
| Check history          | `DESCRIBE HISTORY t`                                        |
| Check physical files   | `SELECT _metadata.file_name FROM t`                         |
| Examine query plan     | `EXPLAIN FORMATTED SELECT * FROM t`                         |

## **20. Official documentation and practical considerations**

Liquid Clustering is generally available for Delta tables starting with Databricks Runtime 15.4 LTS. Advanced functionality has additional runtime and platform requirements.

Official references:

- [Databricks Liquid Clustering documentation](https://docs.databricks.com/aws/en/tables/clustering?utm_source=chatgpt.com)
- [Delta Lake OPTIMIZE](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize?utm_source=chatgpt.com)
- [Data skipping in Databricks](https://docs.databricks.com/aws/en/tables/data-skipping?utm_source=chatgpt.com)
- [Automatic Liquid Clustering](https://www.databricks.com/blog/announcing-automatic-liquid-clustering?utm_source=chatgpt.com)
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations?utm_source=chatgpt.com)

**Notebook considerations:** Since you are using Databricks Free Edition for training, I have avoided SparkContext, JVM APIs and direct filesystem access in the main practical exercise. The notebook has been prepared for execution but has not been run against your workspace. File counts, physical distributions and optimization performance are illustrative, while the generated record counts are deterministic. If optimization produces only one or two files, increase the demonstration dataset size to observe more meaningful data skipping.

## **21. Final summary**

Remember these four concepts when teaching Delta Lake optimization:

| Technology            | Main responsibility                                                     |
| --------------------- | ----------------------------------------------------------------------- |
| **OPTIMIZE**          | Combines small files and performs layout maintenance                    |
| **Z-ORDER**           | Colocates related records to improve data skipping                      |
| **Liquid Clustering** | Maintains a flexible, incremental, clustering-key-based data layout     |
| **VACUUM**            | Physically removes obsolete files after the applicable retention period |

**Liquid Clustering does not change what data is stored. It changes how the data is physically organized, maintained and efficiently accessed.**

It is particularly valuable for large-scale data engineering applications where data continuously arrives, query requirements evolve and traditional partitioning becomes difficult to maintain.
