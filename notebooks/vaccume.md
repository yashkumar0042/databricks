# **Databricks VACUUM – Hands-on Practical Notebook**

This practical demonstrates VACUUM from scratch, including table creation, data insertion, UPDATE, DELETE, time travel, retention configuration and physical file cleanup.

The commands are designed for classroom training using **Databricks Free Edition, serverless compute or classic Databricks compute**, with no external packages or datasets required.

## **1. Practical objectives**

By the end of this exercise, students will understand:

- How Delta Lake creates obsolete Parquet files.
- The difference between logical and physical deletion.
- How to check historical table versions.
- How to configure retention periods.
- How to execute VACUUM DRY RUN.
- How to execute VACUUM without waiting seven days, where supported.
- How VACUUM impacts time travel and data recovery.
- How to use VACUUM FULL and VACUUM LITE.

## **2. Practical workflow**

**Create Delta table**

Insert five sample orders

**UPDATE and DELETE**

Generate obsolete Parquet files

**Time travel**

Access original and deleted records

**VACUUM DRY RUN**

Identify eligible obsolete files

**VACUUM**

Physically remove eligible files

**Validate results**

Compare historical and current queries

# **Lab 1: VACUUM with default retention**

Create a new Databricks notebook, select Python or SQL as the default language and connect to compute.

Execute each code block in a **separate notebook cell**.

## **Cell 1: Check current catalog and schema**

```
%sql

SELECT current_catalog(), current_schema();
```

You can use your existing catalog and schema. If you have already created `demo_catalog.analytics`, you can optionally execute:

```
%sql

USE CATALOG demo_catalog;
USE SCHEMA analytics;
```

Otherwise, continue using your current writable schema.

## **Cell 2: Create a Delta table**

```
%sql

CREATE TABLE vacuum_practice_orders (
    order_id INT,
    customer_name STRING,
    amount DOUBLE,
    status STRING
)
USING DELTA
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'false',
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'delta.logRetentionDuration' = 'interval 30 days'
);
```

### **Why disable deletion vectors?**

Deletion vectors can mark individual records as deleted without immediately rewriting the underlying Parquet files.

For this practical, we want UPDATE and DELETE to generate obsolete files through file rewriting, making VACUUM easier to demonstrate.

This is a classroom configuration, not a general production recommendation.

## **Cell 3: Insert sample data**

```
%sql

INSERT INTO vacuum_practice_orders VALUES
    (101, 'Rahul', 1500, 'PENDING'),
    (102, 'Priya', 2500, 'PENDING'),
    (103, 'Amit', 3500, 'DELIVERED'),
    (104, 'Neha', 4500, 'PENDING'),
    (105, 'Rohit', 5500, 'CANCELLED');
```

## **Cell 4: Display the data**

```
%sql

SELECT *
FROM vacuum_practice_orders
ORDER BY order_id;
```

**Expected output:**

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | PENDING   |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |
| 105      | Rohit         | 5500   | CANCELLED |

## **Cell 5: Check the Delta table history**

```
%sql

DESCRIBE HISTORY vacuum_practice_orders;
```

Expected history for a newly created table:

| version | operation    |
| ------- | ------------ |
| 1       | WRITE        |
| 0       | CREATE TABLE |

Version 0 represents table creation, and version 1 represents the insertion of five records.

## **Cell 6: Check table details**

```
%sql

DESCRIBE DETAIL vacuum_practice_orders;
```

Observe the following columns:

| Column       | Description                 |
| ------------ | --------------------------- |
| format       | Delta                       |
| location     | Physical storage location   |
| numFiles     | Number of active data files |
| sizeInBytes  | Size of active data files   |
| properties   | Table configuration         |
| lastModified | Last modification timestamp |

## **Cell 7: Identify actual Parquet files**

```
%sql

SELECT DISTINCT
    _metadata.file_path AS parquet_file
FROM vacuum_practice_orders;
```

Illustrative output:

```
.../part-00000-abc123.snappy.parquet
```

You can also identify which record belongs to which physical file.

```
%sql

SELECT
    order_id,
    customer_name,
    _metadata.file_name AS parquet_file
FROM vacuum_practice_orders
ORDER BY order_id;
```

Save or observe these file names. We will compare them after UPDATE and DELETE.

## **Cell 8: Update an existing record**

```
%sql

UPDATE vacuum_practice_orders
SET status = 'DELIVERED'
WHERE order_id = 101;
```

## **Cell 9: Delete an existing record**

```
%sql

DELETE FROM vacuum_practice_orders
WHERE order_id = 105;
```

## **Cell 10: Check the latest data**

```
%sql

SELECT *
FROM vacuum_practice_orders
ORDER BY order_id;
```

**Expected output:**

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | DELIVERED |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |

Notice that order 101 has been updated and order 105 has been deleted.

## **Cell 11: Check the new physical files**

```
%sql

SELECT DISTINCT
    _metadata.file_path AS parquet_file
FROM vacuum_practice_orders;
```

Compare this result with Cell 7.

Simplified file-rewriting example. Actual file names and file counts depend on Spark execution.

The old Parquet files may still exist in storage, but they are no longer referenced by the latest table snapshot.

## **Cell 12: Check the table history**

```
%sql

DESCRIBE HISTORY vacuum_practice_orders;
```

Expected output:

| version | operation    |
| ------- | ------------ |
| 3       | DELETE       |
| 2       | UPDATE       |
| 1       | WRITE        |
| 0       | CREATE TABLE |

Automatic maintenance may introduce additional versions. If necessary, use the actual version numbers from your history.

## **Cell 13: Retrieve original data using time travel**

```
%sql

SELECT *
FROM vacuum_practice_orders VERSION AS OF 1
ORDER BY order_id;
```

**Expected output:**

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | PENDING   |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |
| 105      | Rohit         | 5500   | CANCELLED |

Even though Rohit's record was deleted, we can retrieve it from version 1.

## **Cell 14: Compare all table versions**

```
%sql

SELECT 'Version 1' AS version, COUNT(*) AS records
FROM vacuum_practice_orders VERSION AS OF 1

UNION ALL

SELECT 'Version 2', COUNT(*)
FROM vacuum_practice_orders VERSION AS OF 2

UNION ALL

SELECT 'Current Version', COUNT(*)
FROM vacuum_practice_orders;
```

**Expected output:**

| version         | records |
| --------------- | ------- |
| Version 1       | 5       |
| Version 2       | 5       |
| Current Version | 4       |

## **Cell 15: Execute VACUUM DRY RUN**

```
%sql

VACUUM vacuum_practice_orders DRY RUN;
```

**Expected output:**

```
No eligible files returned.
```

### **Why are no files returned?**

The old files were logically removed only a few minutes ago. The default retention period is seven days, so these files are not yet eligible for physical deletion.

## **Cell 16: Execute standard VACUUM**

```
%sql

VACUUM vacuum_practice_orders;
```

The command should complete successfully, but the recently superseded files should remain protected by retention.

## **Cell 17: Test time travel after standard VACUUM**

```
%sql

SELECT *
FROM vacuum_practice_orders VERSION AS OF 1;
```

All five original records should still be accessible.

**Conclusion of Lab 1:** Running VACUUM does not immediately delete every obsolete file. It only deletes eligible files after the retention period expires.

# **Lab 2: Configure custom retention periods**

## **Cell 18: Check existing retention properties**

```
%sql

SHOW TBLPROPERTIES vacuum_practice_orders;
```

Expected properties:

| Key                                | Value            |
| ---------------------------------- | ---------------- |
| delta.deletedFileRetentionDuration | interval 7 days  |
| delta.logRetentionDuration         | interval 30 days |
| delta.enableDeletionVectors        | false            |

## **Cell 19: Change retention to 30 days**

```
%sql

ALTER TABLE vacuum_practice_orders
SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.logRetentionDuration' = 'interval 30 days'
);
```

## **Cell 20: Verify the updated configuration**

```
%sql

SHOW TBLPROPERTIES vacuum_practice_orders;
```

Now obsolete files are protected from standard VACUUM for 30 days after their logical removal.

## **Cell 21: Execute VACUUM with the updated retention**

```
%sql

VACUUM vacuum_practice_orders;
```

In newer Databricks environments, configuring the table property is preferred over specifying retention hours directly in the VACUUM command.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **Cell 22: Restore the default retention configuration**

```
%sql

ALTER TABLE vacuum_practice_orders
SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'delta.logRetentionDuration' = 'interval 30 days'
);
```

# **Lab 3: Immediate VACUUM without waiting seven days**

This is the most important practical for demonstrating physical file deletion during a training session.

Normally, you would have to wait seven days. For this disposable table, we can attempt to override the safety check on compatible compute.

**Warning:** Perform this lab only on the practice table created above, with no concurrent readers or writers.

## **Cell 23: Disable the retention safety check**

```
%sql

SET spark.databricks.delta.retentionDurationCheck.enabled = false;
```

### **Important for Databricks Free Edition**

If you receive an error such as:

```
CONFIG_NOT_AVAILABLE
```

or:

```
Configuration is not available.
```

Your serverless environment does not support changing this configuration. Serverless compute restricts most Spark configuration changes.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



In that case, skip Lab 3 and proceed to Lab 4. To demonstrate immediate physical deletion, use compatible classic compute or allow the normal retention period to expire.

## **Cell 24: Identify files eligible for immediate deletion**

```
%sql

VACUUM vacuum_practice_orders
RETAIN 0 HOURS DRY RUN;
```

Illustrative output:

| path                                              |
| ------------------------------------------------- |
| .../vacuum_practice_orders/part-00000-abc.parquet |
| .../vacuum_practice_orders/part-00000-xyz.parquet |

These represent obsolete files that can now be physically removed.

At this point, no files have actually been deleted.

## **Cell 25: Verify historical data before physical deletion**

```
%sql

SELECT *
FROM vacuum_practice_orders VERSION AS OF 1
ORDER BY order_id;
```

Expected result: Five records.

## **Cell 26: Execute immediate VACUUM**

```
%sql

VACUUM vacuum_practice_orders RETAIN 0 HOURS;
```

This removes eligible obsolete files without waiting for the default retention period.

Physical cleanup of obsolete files while protecting the current table snapshot.

## **Cell 27: Immediately re-enable the safety check**

```
%sql

SET spark.databricks.delta.retentionDurationCheck.enabled = true;
```

## **Cell 28: Validate the current table**

```
%sql

SELECT *
FROM vacuum_practice_orders
ORDER BY order_id;
```

Expected output:

| order_id | customer_name | amount | status    |
| -------- | ------------- | ------ | --------- |
| 101      | Rahul         | 1500   | DELIVERED |
| 102      | Priya         | 2500   | PENDING   |
| 103      | Amit          | 3500   | DELIVERED |
| 104      | Neha          | 4500   | PENDING   |

The current data remains available.

## **Cell 29: Attempt time travel after VACUUM**

```
%sql

SELECT *
FROM vacuum_practice_orders VERSION AS OF 1;
```

Possible error:

```
DELTA_FILE_NOT_FOUND

A file referenced in the transaction log
cannot be found.
```

This is the expected behavior when VACUUM has removed the files required by version 1.

On some classic compute environments, cached data may temporarily allow the historical query to succeed.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **Cell 30: Check whether transaction history still exists**

```
%sql

DESCRIBE HISTORY vacuum_practice_orders;
```

You may see operations such as:

| Operation         |
| ----------------- |
| VACUUM END        |
| VACUUM START      |
| SET TBLPROPERTIES |
| DELETE            |
| UPDATE            |
| WRITE             |
| CREATE TABLE      |

**Important observation:** Transaction history may still exist even though the physical data required by historical versions has been deleted.

VACUUM does not directly delete the transaction log.

## **Cell 31: Attempt to restore an old version**

Optional demonstration — run only on the disposable table.

```
%sql

RESTORE TABLE vacuum_practice_orders
TO VERSION AS OF 1;
```

The operation is expected to fail if the required historical files have been removed.

**Before physical cleanup**

Transaction log availableHistorical files available

RESTORE possible

**After physical cleanup**

Transaction log availableHistorical files missing

RESTORE fails

# **Lab 4: VACUUM FULL vs VACUUM LITE**

These modes are available on supported Databricks runtimes, starting with Databricks Runtime 16.4 LTS as a preview feature.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **Cell 32: Execute VACUUM FULL**

```
%sql

VACUUM vacuum_practice_orders FULL;
```

FULL mode uses both storage directory listing and transaction metadata to identify files eligible for deletion.

## **Cell 33: Insert additional records**

```
%sql

INSERT INTO vacuum_practice_orders VALUES
    (106, 'Karan', 6500, 'PENDING'),
    (107, 'Simran', 7500, 'PENDING');
```

## **Cell 34: Update the newly inserted records**

```
%sql

UPDATE vacuum_practice_orders
SET status = 'DELIVERED'
WHERE order_id IN (106, 107);
```

## **Cell 35: Execute VACUUM LITE**

```
%sql

VACUUM vacuum_practice_orders LITE;
```

LITE mode relies on the transaction log instead of performing a complete storage listing.

| FULL                            | LITE                                   |
| ------------------------------- | -------------------------------------- |
| Lists physical storage          | Avoids full storage listing            |
| Reads transaction log           | Reads transaction log                  |
| Can clean eligible orphan files | Cannot identify untracked orphan files |
| More discovery overhead         | Generally less discovery overhead      |

If LITE fails because of insufficient transaction history or a missing previous successful VACUUM, execute FULL mode first. Recently removed files will still be protected by the configured retention period.

# **Lab 5: OPTIMIZE followed by VACUUM**

This practical demonstrates how OPTIMIZE and VACUUM complement each other.

## **Cell 36: Create another Delta table**

```
%sql

CREATE TABLE vacuum_optimize_demo (
    id BIGINT,
    customer_name STRING,
    amount DOUBLE
)
USING DELTA
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'false',
    'delta.autoOptimize.autoCompact' = 'false'
);
```

## **Cell 37: Generate multiple small files**

Switch to a Python notebook cell.

```
%pythonfor i in range(10):    spark.sql(f"""        INSERT INTO vacuum_optimize_demo        SELECT            id + {i * 10000},            CONCAT('Customer_', id),            CAST(id * 10 AS DOUBLE)        FROM RANGE(10000)    """)print("100,000 records inserted successfully")
```

This performs ten separate write transactions.

## **Cell 38: Verify the record count**

```
%sql

SELECT COUNT(*) AS total_records
FROM vacuum_optimize_demo;
```

Expected output:

| total_records |
| ------------- |
| 100000        |

## **Cell 39: Check file count before OPTIMIZE**

```
%sql

DESCRIBE DETAIL vacuum_optimize_demo;
```

Observe the `numFiles` and `sizeInBytes` columns.

## **Cell 40: Execute OPTIMIZE**

```
%sql

OPTIMIZE vacuum_optimize_demo;
```

## **Cell 41: Check file count after OPTIMIZE**

```
%sql

DESCRIBE DETAIL vacuum_optimize_demo;
```

Illustrative output comparison:

| Metric                   | Before OPTIMIZE | After OPTIMIZE |
| ------------------------ | --------------- | -------------- |
| Active files             | 10              | 1              |
| Total records            | 100,000         | 100,000        |
| Obsolete files generated | 0               | 10             |

Actual file counts depend on your runtime, file sizes and automatic optimization settings.

## **Cell 42: Execute VACUUM DRY RUN**

```
%sql

VACUUM vacuum_optimize_demo DRY RUN;
```

## **Cell 43: Execute VACUUM**

```
%sql

VACUUM vacuum_optimize_demo;
```

The compacted files remain active. Obsolete small files will only be removed once they become eligible under the retention policy.

## **Cell 44: Verify data integrity**

```
%sql

SELECT COUNT(*) AS total_records
FROM vacuum_optimize_demo;
```

Expected output:

```
100000
```

Neither OPTIMIZE nor VACUUM should change the current business records.

# **Lab 6: Execute VACUUM using PySpark**

You can perform all VACUUM operations using `spark.sql()`.

## **Cell 45: Read the Delta table**

```
%pythondf = spark.table("vacuum_practice_orders")display(df)
```

## **Cell 46: Check table history**

```
%pythonhistory_df = spark.sql("""    DESCRIBE HISTORY vacuum_practice_orders""")display(history_df.select(    "version",    "timestamp",    "operation"))
```

## **Cell 47: Execute DRY RUN**

```
%pythonvacuum_files = spark.sql("""    VACUUM vacuum_practice_orders DRY RUN""")display(vacuum_files)
```

## **Cell 48: Execute VACUUM**

```
%pythonspark.sql("""    VACUUM vacuum_practice_orders""")
```

## **Cell 49: Create a reusable VACUUM function**

```
%pythondef vacuum_table(table_name, dry_run=True):    if dry_run:        query = f"VACUUM {table_name} DRY RUN"    else:        query = f"VACUUM {table_name}"    print(f"Executing: {query}")    result = spark.sql(query)    display(result)
```

## **Cell 50: Test the reusable function**

```
%pythonvacuum_table(    "vacuum_practice_orders",    dry_run=True)
```

## **Cell 51: Execute actual cleanup**

```
%pythonvacuum_table(    "vacuum_practice_orders",    dry_run=False)
```

This function can be extended into a reusable Databricks maintenance notebook for trusted table names.

# **Lab 7: Cleanup and reset the practical**

Execute these commands only after completing all demonstrations. They will drop both practice tables.

## **Cell 52: Drop practice tables**

```
%sql

DROP TABLE IF EXISTS vacuum_practice_orders;

DROP TABLE IF EXISTS vacuum_optimize_demo;
```

You can now restart the practical from Cell 2.

## **Final practical observations**

| Experiment                              | Expected observation                            |
| --------------------------------------- | ----------------------------------------------- |
| INSERT                                  | Creates Parquet files                           |
| UPDATE                                  | Can create replacement files                    |
| DELETE                                  | Logically removes records                       |
| Time travel before VACUUM               | Historical data available                       |
| VACUUM DRY RUN                          | Identifies eligible files                       |
| Default VACUUM immediately after DELETE | Recently removed files retained                 |
| VACUUM RETAIN 0 HOURS                   | Eligible obsolete files physically deleted      |
| Time travel after physical cleanup      | Fails when required files are missing           |
| DESCRIBE HISTORY after VACUUM           | Retained transaction history remains accessible |
| OPTIMIZE                                | Compacts eligible small files                   |
| VACUUM FULL                             | Storage-based file discovery and cleanup        |
| VACUUM LITE                             | Transaction-log-based file discovery            |

## **Most important commands for classroom demonstration**

```
-- Create historical versions
UPDATE vacuum_practice_orders
SET status = 'DELIVERED'
WHERE order_id = 101;

DELETE FROM vacuum_practice_orders
WHERE order_id = 105;

-- Check history
DESCRIBE HISTORY vacuum_practice_orders;

-- Historical query
SELECT *
FROM vacuum_practice_orders VERSION AS OF 1;

-- Preview cleanup
VACUUM vacuum_practice_orders DRY RUN;

-- Execute cleanup
VACUUM vacuum_practice_orders;

-- Check retention
SHOW TBLPROPERTIES vacuum_practice_orders;
```
