# Databricks OPTIMIZE

**Delta Lake training guide and practical notebook | 1 million records**

## 1. What is OPTIMIZE?

OPTIMIZE is a Delta Lake maintenance command that rewrites data files to improve physical layout and reduce the small-file problem. Frequent inserts, updates, streaming and incremental loads can create many small Parquet files. Discovering, opening and scheduling reads of these files adds overhead. Plain OPTIMIZE performs bin packing: it combines eligible small files into fewer, larger files without changing logical business data.

![Figure 1. File compaction before and after.](optimize_assets/01_compaction.png)

| Parameter | Before OPTIMIZE | After OPTIMIZE |
|---|---|---|
| Record count | 1,000,000 | 1,000,000 |
| Active files | Many | Fewer if compaction occurs |
| Average file size | Small | Larger |
| Schema and values | Same | Same |
| File reading overhead | Higher | Generally lower |
| Delta version | Existing | New version if files are rewritten |

## 2. Hands-on lab setup

Create an e-commerce orders Delta table with 10 batches of 100,000 rows. Use Python as the notebook default language, attach supported Databricks compute, and ensure permission to create tables in the current schema. No packages are required. The lab uses spark.sql() and avoids SparkContext and restricted session-level settings, which is helpful for Free Edition/serverless. Table-level settings or predictive optimization controls may still be restricted.

**Important:** Sample outputs and visual file counts, sizes and elapsed times are illustrative, not actual Databricks results. Row counts and sums are deterministic. Run each Python cell separately in sequence. Import the companion .py notebook through Workspace → Import → Upload, or copy the code cells below. A fresh unique table name avoids overwriting existing data. If ingestion fails partway, restart at cell 1 to avoid duplicate data.

![Figure 2. Lab workflow.](optimize_assets/02_workflow.png)

# 3. Cell-by-cell practical demonstration

## Cell 1: Initialize the environment

```python
from uuid import uuid4
from time import perf_counter

ctx = spark.sql("""
    SELECT current_catalog() AS catalog_name,
           current_schema() AS schema_name
""").first()
catalog, schema = ctx.catalog_name, ctx.schema_name
name = "optimize_orders_demo_" + uuid4().hex[:8]
def quote_identifier(value):
    return "`" + value.replace("`", "``") + "`"
TABLE = ".".join(quote_identifier(x) for x in (catalog, schema, name))
BATCH_SIZE, BATCHES = 100_000, 10
print("Table:", TABLE)
print("Planned rows:", BATCH_SIZE * BATCHES)
```

**Expected / sample output**

```text
Table: `workspace`.`default`.`optimize_orders_demo_a12b34cd`
Planned rows: 1000000
```

**Explanation:** Discover the current catalog and schema, build a unique fully qualified table name, and configure 10 append batches. The actual name varies.

## Cell 2: Create a Delta table

```python
spark.sql(f"""
CREATE TABLE {TABLE} (
  order_id BIGINT, customer_id BIGINT, amount BIGINT,
  status STRING, payload STRING
) USING DELTA
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'false',
  'delta.autoOptimize.autoCompact' = 'false'
)
""").collect()
try:
    spark.sql(f"ALTER TABLE {TABLE} DISABLE PREDICTIVE OPTIMIZATION").collect()
    print("Predictive optimization disabled for lab table.")
except Exception as exc:
    print("Predictive optimization could not be disabled:", str(exc)[:350])
print("Table created:", TABLE)
display(spark.sql(f"DESCRIBE DETAIL {TABLE}").select("format", "numFiles", "sizeInBytes", "partitionColumns"))
```

**Expected / sample output**

| format | numFiles | sizeInBytes | partitionColumns |
|---|---:|---:|---|
| delta | 0 | 0 | [] |

**Explanation:** Create an unpartitioned managed Delta table. The optimized-write property controls write-time layout, autoCompact controls post-write compaction, and predictive optimization automates maintenance. We disable these where permitted only to expose small files in the lab; keep them enabled where appropriate in production. If the predictive optimization setting is unsupported, the notebook continues.

## Cell 3: Insert one million rows in ten batches

```python
assert spark.sql(f"SELECT COUNT(*) AS n FROM {TABLE}").first().n == 0, "Table not empty; restart at cell 1 to avoid duplicate data."
for i in range(BATCHES):
    start, end = i * BATCH_SIZE, (i + 1) * BATCH_SIZE
    spark.sql(f"""
    INSERT INTO {TABLE}
    SELECT id, pmod(id, 10000), 100 + pmod(id, 1000),
      CASE pmod(id, 3) WHEN 0 THEN 'PLACED' WHEN 1 THEN 'SHIPPED' ELSE 'DELIVERED' END,
      sha2(CAST(id AS STRING), 256)
    FROM range({start}, {end}, 1, 2)
    """).collect()
    print(f"Batch {i+1}/{BATCHES}: IDs {start} to {end-1} inserted")
```

**Expected / sample output**

```text
Batch 1/10: IDs 0 to 99999 inserted
Batch 2/10: IDs 100000 to 199999 inserted
...
Batch 10/10: IDs 900000 to 999999 inserted
```

**Explanation:** Each INSERT is a separate transaction. range(start, end, step, numPartitions) requests two input partitions per batch, not a guaranteed two output files. The SHA-256 payload avoids an unrealistically tiny highly compressible dataset. Ten writes may yield 20 files, but runtime write behavior determines the actual count.

![Figure 3. Incremental batch ingestion.](optimize_assets/03_ingestion.png)

## Cell 4: Verify rows and capture baseline

```python
display(spark.sql(f"SELECT order_id, customer_id, amount, status FROM {TABLE} ORDER BY order_id LIMIT 5"))
validation_sql = f"""
SELECT COUNT(*) AS row_count, COUNT(DISTINCT order_id) AS distinct_ids,
       SUM(amount) AS total_amount, MIN(order_id) AS min_id, MAX(order_id) AS max_id
FROM {TABLE}
"""
rows_before = spark.sql(validation_sql).first()
display(spark.createDataFrame([rows_before]))
def table_stats():
    return spark.sql(f"DESCRIBE DETAIL {TABLE}").select("numFiles", "sizeInBytes").first().asDict()
before = table_stats()
print("Active files before:", before["numFiles"])
print("Active size (MiB):", round(before["sizeInBytes"] / 1024**2, 2))
if before["numFiles"] <= 1:
    print("WARNING: Automatic optimization or the writer already compacted this table. See troubleshooting below.")
```

**Expected / sample output**

| order_id | customer_id | amount | status |
|---:|---:|---:|---|
| 0 | 0 | 100 | PLACED |
| 1 | 1 | 101 | SHIPPED |
| 2 | 2 | 102 | DELIVERED |
| 3 | 3 | 103 | PLACED |
| 4 | 4 | 104 | SHIPPED |

| Metric | Value |
|---|---:|
| row_count | 1,000,000 |
| distinct_ids | 1,000,000 |
| total_amount | 599,500,000 |
| min_id | 0 |
| max_id | 999,999 |

```text
Active files before: 20
Active size (MiB): 48.0
```

**Explanation:** DESCRIBE DETAIL exposes active file count and active data size, not the total storage occupied by historical files. Save these metrics and business aggregates to compare after optimization.

## Cell 5: Show actual Parquet file inventory

```python
def file_inventory():
    return spark.sql(f"""
      SELECT _metadata.file_path AS file_path,
             COUNT(*) AS rows_in_file,
             MAX(_metadata.file_size) AS file_bytes,
             ROUND(MAX(_metadata.file_size) / 1048576.0, 2) AS file_mib
      FROM {TABLE}
      GROUP BY _metadata.file_path ORDER BY file_path
    """)
display(file_inventory())
```

**Expected / sample output**

| File (shortened) | Rows | MiB |
|---|---:|---:|
| part-00000-abc.parquet | 50,000 | 2.40 |
| part-00001-def.parquet | 50,000 | 2.40 |
| part-00000-ghi.parquet | 50,000 | 2.40 |
| part-00001-jkl.parquet | 50,000 | 2.40 |
| ... | ... | ... |
| Total: 20 files | 1,000,000 | 48.00 |

**Explanation:** The hidden _metadata column supplies physical file paths and file sizes. Grouping by file path shows how many records each active file contains. This provides direct evidence of the small-file problem.

![Figure 4. Example physical file distribution.](optimize_assets/04_inventory.png)

## Cell 6: Run a business query before OPTIMIZE

```python
query = f"SELECT COUNT(*) AS orders, SUM(amount) AS total_amount FROM {TABLE} WHERE amount >= 900"
def run_query():
    t = perf_counter()
    result = spark.sql(query).collect()
    elapsed = perf_counter() - t
    print(f"Elapsed seconds: {elapsed:.3f}")
    display(spark.createDataFrame(result))
    return result, elapsed
result_before, seconds_before = run_query()
```

**Expected / sample output**

| orders | total_amount |
|---:|---:|
| 200,000 | 199,900,000 |

```text
Elapsed seconds: 4.200
```

**Explanation:** Filter orders with amount >= 900, count qualifying rows and sum amounts. The result is deterministic; the elapsed time is not. A single timing can be affected by cache and compute startup.

## Cell 7: Execute OPTIMIZE

```python
optimize_result = spark.sql(f"OPTIMIZE {TABLE}")
display(optimize_result)
```

**Expected / sample output**

| Simplified nested metric | Example |
|---|---:|
| numFilesAdded | 2 |
| numFilesRemoved | 20 |
| Average removed file size | 2.4 MiB |
| Average added file size | 22.5 MiB |
| Partitions optimized | 1 |

**Explanation:** The basic SQL syntax is OPTIMIZE table_name. Delta identifies eligible small files, reads their records, writes new larger Parquet files, and commits add/remove actions. Expand the metrics field in the result grid. Removed files leave the current snapshot but are not immediately physically deleted.

![Figure 5. Internal compaction workflow.](optimize_assets/05_internals.png)

## Cell 8: Verify file count after OPTIMIZE

```python
after = table_stats()
print("Active files after:", after["numFiles"])
print("Active size (MiB):", round(after["sizeInBytes"] / 1024**2, 2))
display(file_inventory())
```

**Expected / sample output**

```text
Active files after: 2
Active size (MiB): 45.0
```

| File (shortened) | Rows | MiB |
|---|---:|---:|
| part-00000-opt-xyz.parquet | 500,000 | 22.50 |
| part-00001-opt-pqr.parquet | 500,000 | 22.50 |
| Total: 2 files | 1,000,000 | 45.00 |

**Explanation:** New file names and larger average sizes demonstrate physical rewriting. Actual output files may have unequal row counts because bin packing targets file size, not record count. Active size can increase or decrease.

![Figure 6. Visible before/after comparison.](optimize_assets/06_after.png)

## Cell 9: Repeat query and validate data

```python
result_after, seconds_after = run_query()
rows_after = spark.sql(validation_sql).first()
display(spark.createDataFrame([rows_after]))
assert rows_before == rows_after, "Validation metrics differ!"
assert result_before == result_after, "Business query result differs!"
assert rows_after.row_count == BATCH_SIZE * BATCHES
print("PASS: row count, distinct IDs, total amount, ID range and business query results match.")
```

**Expected / sample output**

| orders | total_amount |
|---:|---:|
| 200,000 | 199,900,000 |

```text
Elapsed seconds: 1.800
PASS: row count, distinct IDs, total amount, ID range and business query results match.
```

**Explanation:** The business query and validation metrics must match. These checks demonstrate consistency of the selected metrics, not exhaustive row-by-row equality. Fewer files can reduce file overhead, but a speedup is not guaranteed. Plain OPTIMIZE does not guarantee business-key-based data skipping.

## Cell 10: Generate comparison and chart-ready data

```python
def avg_mib(s):
    return round(s["sizeInBytes"] / max(s["numFiles"], 1)
                 / 1024**2, 3)

comparison = spark.createDataFrame([
    ("Before", before["numFiles"],
     round(before["sizeInBytes"] / 1024**2, 3),
     avg_mib(before), rows_before.row_count,
     round(seconds_before, 3)),
    ("After", after["numFiles"],
     round(after["sizeInBytes"] / 1024**2, 3),
     avg_mib(after), rows_after.row_count,
     round(seconds_after, 3))
], ["stage", "active_files", "active_mib", "average_file_mib",
    "row_count", "query_seconds"])

display(comparison)
if before["numFiles"]:
    reduction = 100 * (before["numFiles"] - after["numFiles"])
    print(f"File count reduction: {reduction / before['numFiles']:.2f}%")
```

**Expected / sample output**

| Metric | Before | After |
|---|---:|---:|
| Records | 1,000,000 | 1,000,000 |
| Active Parquet files | 20 | 2 |
| Active table size | 48 MiB | 45 MiB |
| Average file size | 2.4 MiB | 22.5 MiB |
| Query elapsed time | 4.2 sec | 1.8 sec |

**Explanation:** Use the actual output to create a bar chart in Databricks: add visualization, choose Bar Chart, set X to stage and Y to active_files. Repeat for average_file_mib or query_seconds. Inspect See performance/query profile for scan and I/O metrics; repeat queries before drawing timing conclusions.

![Figure 7. Example before-and-after charts.](optimize_assets/07_comparison.png)

## Cell 11: Audit table history

```python
display(spark.sql(f"DESCRIBE HISTORY {TABLE}").selectExpr(
    "version", "timestamp", "operation",
    "operationMetrics['numRemovedFiles'] AS files_removed",
    "operationMetrics['numAddedFiles'] AS files_added",
    "operationMetrics['numOutputRows'] AS output_rows"
))
```

**Expected / sample output**

| Version | Operation | Removed | Added | Output rows |
|---:|---|---:|---:|---:|
| 12 | OPTIMIZE | 20 | 2 | null |
| 11 | WRITE | null | null | 100,000 |
| 10 | WRITE | null | null | 100,000 |
| ... | WRITE | null | null | 100,000 |
| 1 | Metadata operation | null | null | null |
| 0 | CREATE TABLE | null | null | null |

**Explanation:** DESCRIBE HISTORY exposes operation metrics; version numbers and keys depend on actual transactions. A successful compaction reports added and removed files. The Delta transaction log tracks the current snapshot.

![Figure 8. Snapshot transition in the transaction log.](optimize_assets/08_transaction_log.png)

Conceptual transaction log entries:

```json
{"remove": {"path": "old-file-01.parquet", "dataChange": false}}
{"remove": {"path": "old-file-02.parquet", "dataChange": false}}
{"add": {"path": "new-file-01.parquet", "dataChange": false}}
```

dataChange: false means the operation reorganizes existing data rather than changing logical records. The entries above are simplified, not actual log contents.

## Cell 12: Run plain OPTIMIZE a second time

```python
second_before = table_stats()
display(spark.sql(f"OPTIMIZE {TABLE}"))
second_after = table_stats()
print("Files before second OPTIMIZE:", second_before["numFiles"])
print("Files after second OPTIMIZE:", second_after["numFiles"])
```

**Expected / sample output**

```text
Files before second OPTIMIZE: 2
Files after second OPTIMIZE: 2
```

| Metric | Example |
|---|---:|
| numFilesAdded | 0 |
| numFilesRemoved | 0 |

**Explanation:** Plain bin packing is idempotent for unchanged data. If files have already been compacted and there are no concurrent writes or automated changes, the second operation generally does no additional work.

# 4. Additional experiment: insert data after OPTIMIZE

![Figure 9. Incremental ingestion after compaction.](optimize_assets/09_incremental.png)

```python
spark.sql(f"""
    INSERT INTO {TABLE}
    SELECT id, pmod(id, 10000), 100 + pmod(id, 1000),
           'PLACED', sha2(CAST(id AS STRING), 256)
    FROM range(1000000, 1100000, 1, 4)
""").collect()

display(spark.sql(f"DESCRIBE DETAIL {TABLE}")
             .select("numFiles", "sizeInBytes"))
```

Expected: 100,000 additional rows, making 1,100,000 total. File counts vary. Run another compaction:

```python
display(spark.sql(f"OPTIMIZE {TABLE}"))
```

Existing large files may be retained or rewritten as appropriate. Run the append cell only once to avoid duplicate IDs.

# 5. Does OPTIMIZE group by customer_id?

No. Plain OPTIMIZE performs file-size-based compaction, not customer-based grouping.

![Figure 10. Customer records need not be grouped after plain compaction.](optimize_assets/10_customer_grouping.png)

To improve locality by customer_id, consider Z-ORDER on a compatible non-liquid-clustered table:

```python
display(spark.sql(f"""
    OPTIMIZE {TABLE} ZORDER BY (customer_id)
"""))
```

| Technique | Main purpose |
|---|---|
| OPTIMIZE | Bin-pack eligible small files |
| Z-ORDER | Improve column locality and data skipping |
| Liquid Clustering | Organize data using adaptable clustering keys |
| Partitioning | Divide data by partition-column values |

# 6. OPTIMIZE vs VACUUM

![Figure 11. Rewriting files vs physically deleting obsolete files.](optimize_assets/11_vacuum.png)

| Feature | OPTIMIZE | VACUUM |
|---|---|---|
| Main purpose | Improve file layout | Clean obsolete files |
| Combines small files | Yes | No |
| Creates new Parquet files | When compaction occurs | No |
| Physically deletes obsolete files | No | Yes, when eligible |
| Improves scan efficiency | Can improve | Not primary purpose |
| Reduces obsolete storage | Not immediately | Yes |
| Affects historical time travel | Not by itself | Can remove historical files |

# 7. File compaction simulator

For idealized packing, estimated output files = min(input file count, ceiling(total data size / target file size)). Reduction = (1 − output/input) × 100%. Average output size = total data size / output files. The original chat's interactive simulator is represented as a static worked example in these files. It assumes unchanged compressed size, no partition boundaries, and ideal packing; actual results vary.

![Figure 12. Static simulator example: 100 files × 5 MiB, target 128 MiB.](optimize_assets/12_simulator.png)

# 8. Troubleshooting in Free Edition

| Problem | Reason | Solution |
|---|---|---|
| One file before OPTIMIZE | Automatic compaction or optimized writes | Inspect properties; try more smaller appends |
| OPTIMIZE removes zero files | No eligible files | Inspect file sizes and history |
| Spark config unavailable | Serverless restrictions | Use supported table properties |
| Query slower after OPTIMIZE | Cache, startup, data skipping or compute variation | Repeat and compare query profiles |
| Storage increases after OPTIMIZE | Old and new files coexist | Wait for retention; use VACUUM when eligible |
| Cannot disable predictive optimization | Feature or permissions | Continue and inspect actual counts |

# 9. Production guidance and interview points

| Use case | Recommendation |
|---|---|
| Frequent incremental ingestion | Compact periodically or use automatic maintenance |
| Streaming | Monitor small-file accumulation |
| Frequent MERGE operations | Compact when eligible files accumulate |
| Large analytical tables | Optimize based on workload and layout |
| Already optimized tables | Avoid unnecessary manual maintenance |
| Unity Catalog managed tables | Prefer predictive optimization where supported |

- OPTIMIZE solves the small-file problem using bin packing for standard compaction.
- It reorganizes physical storage without changing logical business data.
- It does not guarantee grouping by business column.
- On partitioned tables, compaction occurs within partition boundaries.
- File changes are recorded in the Delta transaction log.
- Plain bin-packing optimization is idempotent.
- VACUUM physically removes eligible obsolete files; OPTIMIZE does not.

**In simple terms: OPTIMIZE reduces the number of files Spark needs to manage, not the number of records in the table.**

## Optional lab cleanup

Uncomment only if you want to remove the uniquely named practice table.

```python
# spark.sql(f"DROP TABLE IF EXISTS {TABLE}").collect()
print("Lab table retained:", TABLE)
```

## References for further study

- [Databricks: Optimize data file layout](https://docs.databricks.com/aws/en/delta/optimize)
- [Databricks: Control data file size](https://docs.databricks.com/aws/en/delta/tune-file-size)
- [Databricks: File metadata column](https://docs.databricks.com/aws/en/ingestion/file-metadata-column)
- [Databricks: Table history](https://docs.databricks.com/aws/en/delta/history)

All charts and outputs are examples, not measured results from a live workspace. The code is intended to be executed in Databricks.
