# **VACUUM in Databricks – Retention and Cleanup**

## **1. What is VACUUM in Delta Lake?**

**VACUUM is a Delta Lake maintenance operation that permanently removes obsolete or unreferenced data files from the underlying storage after a specified retention period.**

Whenever we perform operations such as UPDATE, DELETE, MERGE or OPTIMIZE on a Delta table, old Parquet files can remain in cloud storage even though they are no longer required by the current version of the table.

These files are retained to support:

- Time travel
- Historical data recovery
- Concurrent transactions
- Long-running queries
- Streaming workloads
- Table restoration

However, retaining unnecessary files indefinitely increases storage costs. VACUUM helps reclaim this storage by physically deleting eligible files.

**Default data file retention period: 7 days (168 hours).**

## **2. Why is VACUUM required?**

Consider an e-commerce company that maintains an orders table containing millions of records. The company frequently updates order statuses, cancels orders, merges incoming records and optimizes its tables.

Over time, these operations can generate many obsolete Parquet files.

| Problem                             | How VACUUM helps                                          |
| ----------------------------------- | --------------------------------------------------------- |
| Increasing storage consumption      | Removes obsolete data files                               |
| High cloud storage costs            | Reclaims unnecessary storage                              |
| Old files accumulating after UPDATE | Deletes eligible obsolete files                           |
| Old files accumulating after DELETE | Physically removes eligible files                         |
| Obsolete files after OPTIMIZE       | Removes old uncompacted files                             |
| Data retention requirements         | Supports physical cleanup as part of a retention strategy |

VACUUM primarily optimizes **storage utilization and lifecycle management**, rather than directly optimizing SQL query execution.

## **3. Logical deletion vs physical deletion**

Delta Lake separates logical changes to a table from the physical removal of its data files.

Active files

Obsolete file

In the above example:

1. Initially, the Delta table contains File A, File B and File C.
2. An UPDATE operation modifies records in File B.
3. Delta Lake creates File D containing the modified records in this simplified copy-on-write example.
4. File B is logically removed from the current table snapshot but remains in physical storage.
5. After the retention period, VACUUM physically deletes File B.

Before VACUUM removes File B, a historical query can still access it using time travel, provided the necessary transaction history is available.

## **4. VACUUM architecture and internal workflow**

A Delta table has two important storage components:

- **Data files:** Parquet files containing actual business records.
- **Transaction log (**`_delta_log`**):** Metadata containing transaction history, table versions and references to data files.

Conceptual architecture of VACUUM FULL

### **Internal execution phases**

| Phase   | Description                                 |
| ------- | ------------------------------------------- |
| Phase 1 | Read the Delta transaction log              |
| Phase 2 | Identify active and logically removed files |
| Phase 3 | List storage files in FULL mode             |
| Phase 4 | Evaluate the configured retention threshold |
| Phase 5 | Identify files eligible for removal         |
| Phase 6 | Issue physical deletion requests to storage |

In classic Databricks compute, file discovery in FULL mode can use Spark executors in parallel, while physical deletion is coordinated by the driver.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **5. Understanding the retention period**

The retention period determines how long obsolete data files should be protected from VACUUM after being logically removed.

For example, suppose File A was created on November 1 but was logically removed on November 10.

The seven-day retention period starts from **November 10, not November 1.**

Eligibility starts after the retention period expires. Actual deletion requires VACUUM to run.

### **Retention configuration properties**

Delta Lake maintains two separate retention properties.

| Property                             | Default | Purpose                              |
| ------------------------------------ | ------- | ------------------------------------ |
| `delta.deletedFileRetentionDuration` | 7 days  | Retention of obsolete data files     |
| `delta.logRetentionDuration`         | 30 days | Retention of transaction log history |

Both data files and transaction log information are required for time travel.

VACUUM does not directly clean up the transaction log. Delta Lake manages log cleanup separately during its checkpoint-related maintenance.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **Configure a 30-day retention policy**

```
ALTER TABLE orders
SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.logRetentionDuration' = 'interval 30 days'
);
```

### **Configure a 90-day retention policy**

```
ALTER TABLE orders
SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 90 days',
    'delta.logRetentionDuration' = 'interval 90 days'
);
```

### **View configured retention properties**

```
SHOW TBLPROPERTIES orders;
```

**Important:** Increasing retention does not recover files already removed by previous VACUUM operations.

## **6. VACUUM syntax and commands**

### **6.1 Default VACUUM**

```
VACUUM orders;
```

Uses the configured data file retention policy, which defaults to seven days.

### **6.2 VACUUM DRY RUN**

```
VACUUM orders DRY RUN;
```

Returns up to 1,000 candidate file paths without physically deleting them.

This is recommended before running manual maintenance on important tables.

Example output:

| path                       |
| -------------------------- |
| /orders/part-00001.parquet |
| /orders/part-00005.parquet |
| /orders/part-00009.parquet |

### **6.3 VACUUM with explicit retention**

Traditional syntax:

```
VACUUM orders RETAIN 168 HOURS;
```

```
VACUUM orders RETAIN 720 HOURS;
```

| Hours | Retention |
| ----- | --------- |
| 168   | 7 days    |
| 336   | 14 days   |
| 720   | 30 days   |
| 2160  | 90 days   |

**Important for newer Databricks environments**

Databricks Runtime 18.0 and newer environments use the table retention property rather than ordinary nonzero `RETAIN` arguments. Similar restrictions apply to Unity Catalog managed tables in earlier runtimes.

For Databricks serverless training, prefer configuring `delta.deletedFileRetentionDuration` and then executing `VACUUM`.

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+2

## **7. VACUUM FULL vs VACUUM LITE**

Databricks supports two VACUUM execution modes.

**VACUUM FULL**

Storage listing and transaction metadata

**VACUUM LITE**

Avoids full storage listing

### **VACUUM FULL**

```
VACUUM orders FULL;
```

This is the default mode. It is useful for comprehensive table directory cleanup, including eligible orphan files that were never successfully committed.

### **VACUUM LITE**

```
VACUUM orders LITE;
```

Uses the transaction log to discover eligible obsolete files without listing the complete table directory.

| Feature                          | FULL      | LITE                |
| -------------------------------- | --------- | ------------------- |
| Full storage listing             | Yes       | No                  |
| Transaction log usage            | Yes       | Yes                 |
| Orphan file cleanup              | Yes       | No                  |
| File discovery overhead          | Higher    | Generally lower     |
| Default mode                     | Yes       | No                  |
| Large-scale frequent maintenance | Supported | Particularly useful |

LITE requires sufficient transaction history and a successful previous VACUUM within the transaction-log retention window. If those requirements are not met, run FULL mode. Availability depends on runtime support.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



# **8. Practical Databricks notebook – VACUUM demonstration**

The following lab demonstrates logical deletion, historical queries, retention and physical cleanup.

**Environment:** Databricks Free Edition, serverless compute or a compatible Databricks Runtime. No additional Python packages are required.

Execute each code block in a separate notebook cell.

### **Step 1: Create a Delta table**

Disable deletion vectors for this particular demonstration so that changes can be demonstrated using file rewriting.

```
%sql

CREATE TABLE vacuum_orders_demo (
    order_id INT,
    customer_name STRING,
    amount DOUBLE,
    status STRING
)
USING DELTA
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'false'
);
```

### **Step 2: Insert sample records**

```
%sql

INSERT INTO vacuum_orders_demo VALUES
    (101, 'Rahul', 1500, 'PENDING'),
    (102, 'Priya', 2500, 'PENDING'),
    (103, 'Amit', 3500, 'DELIVERED'),
    (104, 'Neha', 4500, 'PENDING'),
    (105, 'Rohit', 5500, 'CANCELLED');
```

### **Step 3: Display the original data**

```
%sql

SELECT * FROM vacuum_orders_demo
ORDER BY order_id;
```

Expected output:

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | PENDING   |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |
| 105      | Rohit         | 5500   | CANCELLED |

### **Step 4: Check the table history**

```
%sql

DESCRIBE HISTORY vacuum_orders_demo;
```

Illustrative output:

| version | operation    |
| ------- | ------------ |
| 1       | WRITE        |
| 0       | CREATE TABLE |

### **Step 5: Update an existing record**

```
%sql

UPDATE vacuum_orders_demo
SET status = 'DELIVERED'
WHERE order_id = 101;
```

Delta Lake can create replacement Parquet files and mark the superseded files as removed in its transaction metadata.

### **Step 6: Delete a record**

```
%sql

DELETE FROM vacuum_orders_demo
WHERE order_id = 105;
```

### **Step 7: Display the current table**

```
%sql

SELECT * FROM vacuum_orders_demo
ORDER BY order_id;
```

Expected output:

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | DELIVERED |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |

The cancelled order is no longer visible.

### **Step 8: Check the transaction history**

```
%sql

DESCRIBE HISTORY vacuum_orders_demo;
```

Illustrative output:

| version | operation    |
| ------- | ------------ |
| 3       | DELETE       |
| 2       | UPDATE       |
| 1       | WRITE        |
| 0       | CREATE TABLE |

### **Step 9: Retrieve the deleted record using time travel**

```
%sql

SELECT *
FROM vacuum_orders_demo VERSION AS OF 1
ORDER BY order_id;
```

Expected output:

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | PENDING   |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |
| 105      | Rohit         | 5500   | CANCELLED |

**Observation:** Even though order 105 was deleted, it can still be retrieved from a previous table version.

### **Step 10: Check table storage information**

```
%sql

DESCRIBE DETAIL vacuum_orders_demo;
```

Important output columns:

| Column       | Description                 |
| ------------ | --------------------------- |
| format       | Delta table format          |
| location     | Physical storage location   |
| numFiles     | Number of active data files |
| sizeInBytes  | Size of active data files   |
| properties   | Table configuration         |
| lastModified | Last modification timestamp |

Note that `sizeInBytes` does not necessarily represent total physical storage usage, because obsolete files can still exist in storage.

### **Step 11: Execute VACUUM DRY RUN**

```
%sql

VACUUM vacuum_orders_demo DRY RUN;
```

Expected result:

An empty list of eligible files when the lab has just been executed and default retention applies.

**Why?**

The files became obsolete only a few minutes ago. Their seven-day retention period has not expired.

### **Step 12: Execute standard VACUUM**

```
%sql

VACUUM vacuum_orders_demo;
```

No recently removed data files should be deleted because the retention period has not expired.

### **Step 13: Validate time travel again**

```
%sql

SELECT *
FROM vacuum_orders_demo VERSION AS OF 1;
```

Expected result: All five original records should remain accessible within the retention window.

## **9. Immediate VACUUM demonstration for classroom training**

Waiting seven days is impractical during a training session. On a compatible classic Databricks compute environment, you can demonstrate immediate physical cleanup by disabling the retention safety check.

**Destructive operation**

Perform this demonstration only on the disposable `vacuum_orders_demo` training table, with no concurrent readers or writers. Never apply zero-hour retention casually to production tables.

### **Step 1: Disable the retention safety check**

```
%sql

SET spark.databricks.delta.retentionDurationCheck.enabled = false;
```

### **Step 2: Preview eligible files**

```
%sql

VACUUM vacuum_orders_demo RETAIN 0 HOURS DRY RUN;
```

Illustrative output:

| path                                   |
| -------------------------------------- |
| /vacuum_orders_demo/part-00001.parquet |
| /vacuum_orders_demo/part-00002.parquet |

### **Step 3: Execute immediate VACUUM**

```
%sql

VACUUM vacuum_orders_demo RETAIN 0 HOURS;
```

This can remove superseded files without waiting for the standard retention interval.

### **Step 4: Re-enable the safety check**

```
%sql

SET spark.databricks.delta.retentionDurationCheck.enabled = true;
```

### **Step 5: Query the current table**

```
%sql

SELECT * FROM vacuum_orders_demo;
```

The four current records remain accessible.

### **Step 6: Attempt historical access**

```
%sql

SELECT *
FROM vacuum_orders_demo VERSION AS OF 1;
```

Possible result:

```
Error: A data file required by the requested
historical table version no longer exists.
```

The exact error depends on the runtime and table configuration. Cached data may also affect the immediate demonstration.

**Serverless limitation:** Databricks Free Edition and serverless compute may restrict changing the Spark safety configuration. If the `SET` command fails, skip the zero-hour demonstration and continue with the safe standard-retention lab.

## **10. VACUUM using PySpark**

You can execute VACUUM through `spark.sql()` without installing any additional packages.

### **Perform a dry run**

```
result = spark.sql("""    VACUUM vacuum_orders_demo DRY RUN""")display(result)
```

### **Execute VACUUM**

```
spark.sql("VACUUM vacuum_orders_demo")
```

### **Configure retention**

```
spark.sql("""    ALTER TABLE vacuum_orders_demo    SET TBLPROPERTIES (        'delta.deletedFileRetentionDuration'            = 'interval 30 days',        'delta.logRetentionDuration'            = 'interval 30 days'    )""")
```

### **Examine transaction history**

```
history_df = spark.sql("""    DESCRIBE HISTORY vacuum_orders_demo""")display(history_df)
```

### **VACUUM using the DeltaTable API**

On environments supporting the Delta Lake Python API:

```
from delta.tables import DeltaTabledelta_table = DeltaTable.forName(    spark,    "vacuum_orders_demo")delta_table.vacuum()
```

For serverless training, `spark.sql()` is generally the simpler approach.

## **11. Impact of VACUUM on Time Travel**

Time travel requires both historical metadata and the corresponding data files.

**Before VACUUM**

Historical transaction log

Historical Parquet files

Time travel succeeds

**After eligible cleanup**

Historical transaction log

Historical files removed

Time travel fails

| Operation               | Before eligible files are vacuumed | After required files are vacuumed   |
| ----------------------- | ---------------------------------- | ----------------------------------- |
| Query current data      | Works                              | Works                               |
| Query historical data   | Works within supported retention   | Fails if required files are missing |
| DESCRIBE HISTORY        | Works                              | Works for retained log history      |
| RESTORE old version     | Possible                           | May fail                            |
| Recover deleted records | Possible                           | Not through missing Delta files     |

In newer Databricks runtimes, time travel can also be blocked beyond the configured retention threshold even when historical data files are still present.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **12. VACUUM vs DELETE vs TRUNCATE vs OPTIMIZE**

| Feature                           | DELETE          | TRUNCATE        | OPTIMIZE          | VACUUM          |
| --------------------------------- | --------------- | --------------- | ----------------- | --------------- |
| Removes records logically         | Yes             | All rows        | No                | No              |
| Removes obsolete files physically | Not immediately | Not immediately | No                | Yes             |
| Compacts small files              | No              | No              | Yes               | No              |
| Supports conditional deletion     | Yes             | No              | N/A               | No              |
| Changes current business data     | Yes             | Yes             | No                | No              |
| Main purpose                      | Row deletion    | Empty table     | Query performance | Storage cleanup |

### **Example**

```
-- Logically delete unwanted records
DELETE FROM orders
WHERE status = 'CANCELLED';

-- Optimize physical file layout
OPTIMIZE orders;

-- Remove eligible obsolete files
VACUUM orders;
```

These three operations serve different purposes and are complementary.

## **13. VACUUM and deletion vectors**

Modern Delta Lake supports deletion vectors, which allow records to be marked as deleted without immediately rewriting the entire Parquet file.

Suppose a Parquet file contains five records and we delete the third record.

In such a situation, VACUUM alone might not remove the deleted record from an active Parquet file.

### **Force physical file rewriting**

```
REORG TABLE orders APPLY (PURGE);
```

Then, after the applicable retention period:

```
VACUUM orders;
```

The workflow is:

`DELETE → REORG APPLY (PURGE) → Retention expiry → VACUUM`

This is particularly important for privacy and data deletion requirements.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **14. VACUUM and concurrent transactions**

Consider two processes working with the same Delta table.

Job A is reading an old table snapshot. Job B updates the table and replaces some data files. Job C runs VACUUM with a dangerously short retention interval.

If Job C deletes files that Job A still needs, Job A may fail.

Retention should therefore exceed the maximum expected duration of concurrent operations and the maximum expected lag of streaming consumers.

This is one of the reasons Databricks recommends retaining obsolete files for at least seven days.

## **15. VACUUM in Medallion Architecture**

Bronze Layer

Raw ingestion and historical replayIllustrative retention: 90 days

Silver Layer

Cleansing, deduplication and MERGEIllustrative retention: 30 days

Gold Layer

Aggregations and business reportingIllustrative retention: 7–30 days

Example retention strategy for an enterprise lakehouse.

| Layer  | Common operations      | VACUUM consideration                        |
| ------ | ---------------------- | ------------------------------------------- |
| Bronze | INSERT, ingestion      | Preserve replay and recovery requirements   |
| Silver | MERGE, UPDATE, DELETE  | Frequent obsolete file generation           |
| Gold   | Aggregation, overwrite | Balance reporting history with storage cost |

These retention values are examples, not mandatory Databricks standards. Data retention should be decided based on business requirements, compliance policies and recovery objectives.

## **16. Storage cost optimization – interactive example**

Suppose an organization maintains a Delta Lake table with frequent MERGE and UPDATE operations.

The longer obsolete files are retained, the greater the potential historical storage overhead.

### **Delta Lake storage retention calculator**

Active table size

1,000 GB

Obsolete files generated per day

20 GB

Retention period

30 days

7d

30d

60d

90d

Assumed storage price ($ per GB/month)

Estimated physical storage

# **1,600 GB**

Monthly storage cost

# **$36.80**

Active: 1000 GB

Historical: 600 GB

Estimated monthly saving if retention is reduced to 7 days

# **$10.58**

Illustrative steady-state model assuming constant file generation and regular VACUUM. Excludes backups, logs, API requests, compute costs and storage versioning.

## **17. Automatic VACUUM using Predictive Optimization**

Databricks provides predictive optimization for eligible Unity Catalog managed tables.

It automatically performs maintenance operations such as:

| Operation | Purpose                      |
| --------- | ---------------------------- |
| OPTIMIZE  | Improve physical data layout |
| VACUUM    | Reclaim obsolete storage     |
| ANALYZE   | Collect optimizer statistics |

Enable predictive optimization at catalog level, subject to permissions and availability:

```
ALTER CATALOG demo_catalog
ENABLE PREDICTIVE OPTIMIZATION;
```

Or at schema level:

```
ALTER SCHEMA demo_catalog.analytics
ENABLE PREDICTIVE OPTIMIZATION;
```

Unity Catalog managed tables

**Predictive optimization engine**

OPTIMIZE

VACUUM

ANALYZE

Automated table maintenance

Predictive optimization reduces the need for manually scheduling VACUUM jobs. Configure your required retention policy before relying on automated cleanup.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on Google Cloud



## **18. VACUUM alternatives**

| Approach                 | Description                            | Recommendation                           |
| ------------------------ | -------------------------------------- | ---------------------------------------- |
| Manual VACUUM            | Execute SQL when required              | Development and small workloads          |
| Scheduled Databricks Job | Periodic maintenance notebook          | Controlled enterprise maintenance        |
| Predictive optimization  | Databricks-managed maintenance         | Eligible Unity Catalog managed tables    |
| Cloud storage lifecycle  | Delete objects based on storage rules  | Not a substitute for Delta-aware cleanup |
| Manual Parquet deletion  | Delete files directly from storage     | Avoid; can corrupt table snapshots       |
| Archival or backup       | Preserve independent historical copies | Long-term recovery requirements          |

Never configure an object-age-based deletion policy to indiscriminately delete Delta table files. A Parquet file can be several years old and still be referenced by the current version of a Delta table.

## **19. Production best practices**

- Maintain a retention period of at least seven days unless a carefully evaluated requirement demands otherwise.
- Perform DRY RUN before unfamiliar manual cleanup operations.
- Configure both data-file retention and transaction-log retention according to recovery requirements.
- Consider streaming consumer lag and concurrent workloads.
- Use predictive optimization where available.
- Keep unrelated files outside the Delta table's storage directory.
- Do not manually delete Parquet files or `_delta_log` files.
- Maintain independent backups for long-term disaster recovery.
- Monitor VACUUM operations and storage consumption.
- Avoid disabling retention safety checks in production.

## **20. Important interview questions**

### **Q1. Does VACUUM delete active data files?**

No. It is designed to remove eligible obsolete or unmanaged files, not data files required by the current table snapshot.

### **Q2. What is the default VACUUM retention period?**

Seven days or 168 hours.

### **Q3. Does VACUUM delete&#x20;**`_delta_log`**&#x20;files?**

No. Transaction log retention is managed separately by Delta Lake.

### **Q4. Can we perform time travel after VACUUM?**

Yes, provided the requested version remains within supported retention and all required data files and log information still exist.

### **Q5. Does VACUUM improve query performance?**

Its primary purpose is storage cleanup. OPTIMIZE is the operation primarily used to improve physical file layout and query performance.

### **Q6. Is VACUUM mandatory after every DELETE?**

No. Cleanup can be performed periodically or automatically.

### **Q7. Can VACUUM remove files older than seven days even if they contain current records?**

No. The age of an active file alone does not make it eligible for deletion.

### **Q8. Can VACUUM be rolled back?**

No. Delta Lake cannot directly reverse the physical removal of files by VACUUM. Recovery would require an independent backup or another storage recovery mechanism.

### **Q9. What is the difference between VACUUM FULL and LITE?**

FULL discovers eligible files through storage listing and metadata. LITE relies on transaction log metadata and avoids complete directory listing.

### **Q10. Why is VACUUM with zero-hour retention dangerous?**

It may prematurely remove files required by running queries, concurrent transactions, streaming workloads or historical recovery.

## **21. Quick revision cheat sheet**

| Command                            | Purpose                                    |
| ---------------------------------- | ------------------------------------------ |
| `VACUUM orders`                    | Standard cleanup                           |
| `VACUUM orders DRY RUN`            | Preview candidate files                    |
| `VACUUM orders FULL`               | Comprehensive cleanup                      |
| `VACUUM orders LITE`               | Metadata-based cleanup                     |
| `DESCRIBE HISTORY orders`          | View retained operation history            |
| `DESCRIBE DETAIL orders`           | Inspect table metadata                     |
| `SHOW TBLPROPERTIES orders`        | Inspect retention configuration            |
| `REORG TABLE orders APPLY (PURGE)` | Rewrite files containing soft-deleted data |
| `OPTIMIZE orders`                  | Optimize physical file layout              |

## **22. Official documentation**

- [Databricks – VACUUM SQL reference](https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum?utm_source=chatgpt.com)
- [Databricks – Remove unused data files with VACUUM](https://docs.databricks.com/aws/en/tables/operations/vacuum?utm_source=chatgpt.com)
- [Databricks – Table history and time travel](https://docs.databricks.com/aws/en/tables/history?utm_source=chatgpt.com)

The notebook examples are designed for classroom execution, but have not been executed against your specific Databricks workspace. File names, operation metrics and runtime-specific errors are illustrative.

**Final takeaway for students:** DELETE removes records logically, OPTIMIZE improves the physical file layout, and VACUUM physically removes eligible obsolete files. The retention period balances storage costs against historical recovery, time travel and operational safety.
