
Module_5_Ingestion_Labs.py
100%
# Databricks notebook source
# MAGIC %md
# MAGIC # Module 5: Real-World Ingestion Patterns
# MAGIC Run all cells in order on a Unity Catalog-enabled Python notebook with writable catalog/schema and volume/table creation rights. Uses AvailableNow. Results are illustrative, not executed against a live Databricks workspace. Each setup run creates isolated tables and directories.

# COMMAND ----------

# Cell 1 — create a clean lab workspace
from uuid import uuid4
import json
from pyspark.sql import functions as F

cat = spark.sql("SELECT current_catalog()").first()[0]
sch = spark.sql("SELECT current_schema()").first()[0]
ns = f"{cat}.{sch}"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ns}.ingestion_lab")
run = uuid4().hex[:8]
root = f"/Volumes/{cat}/{sch}/ingestion_lab/{run}"
def table(name):
    return f"{ns}.{name}_{run}"

dbutils.fs.mkdirs(root)
print(root)

# COMMAND ----------

# Cell 2 — create sample JSON events
def put_events(folder, filename, records):
    path = f"{root}/{folder}"
    dbutils.fs.mkdirs(path)
    payload = "\n".join(json.dumps(r) for r in records)
    dbutils.fs.put(f"{path}/{filename}", payload, True)
    return path

orders = [
    {"order_id": 101, "amount": 250},
    {"order_id": 102, "amount": 400}
]
stream_src = put_events("stream", "orders_01.json", orders)
order_schema = "order_id LONG, amount LONG"
display(spark.read.schema(order_schema).json(stream_src))

# COMMAND ----------

# Cell 3 — first incremental stream run
stream_target = table("stream_orders")
stream_ckpt = f"{root}/checkpoints/stream"

def run_stream():
    df = (spark.readStream.schema(order_schema)
          .json(stream_src))
    q = (df.writeStream.format("delta")
         .outputMode("append")
         .option("checkpointLocation", stream_ckpt)
         .trigger(availableNow=True)
         .toTable(stream_target))
    q.awaitTermination()

run_stream()
display(spark.table(stream_target).orderBy("order_id"))

# COMMAND ----------

# Cell 4 — new file, same checkpoint
put_events("stream", "orders_02.json", [
    {"order_id": 103, "amount": 550}
])

run_stream()
print(spark.table(stream_target).count())

run_stream()
print(spark.table(stream_target).count())

display(spark.table(stream_target).orderBy("order_id"))

# COMMAND ----------

# Cell 5 — incremental SQL inside Python
copy_src = put_events("copy", "batch_01.json", orders)
copy_target = table("copy_orders")
spark.sql(f"CREATE TABLE {copy_target} "
          "(order_id BIGINT, amount BIGINT) USING DELTA")

def run_copy():
    return spark.sql(f"""COPY INTO {copy_target}
      FROM '{copy_src}' FILEFORMAT = JSON""")

display(run_copy())
print(spark.table(copy_target).count())
display(run_copy())
print(spark.table(copy_target).count())

# COMMAND ----------

# Cell 6 — load only newly arrived data
put_events("copy", "batch_02.json", [
    {"order_id": 103, "amount": 550},
    {"order_id": 104, "amount": 720}
])

display(run_copy())
print(spark.table(copy_target).count())
display(spark.table(copy_target).orderBy("order_id"))

# COMMAND ----------

# Cell 7 — load files using cloudFiles
auto_src = put_events("auto", "batch_01.json", orders)
auto_target = table("auto_orders")
auto_schema = f"{root}/schemas/auto"
auto_ckpt = f"{root}/checkpoints/auto"

def run_auto():
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.useManagedFileEvents", "false")
          .option("cloudFiles.schemaLocation", auto_schema)
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaEvolutionMode", "rescue")
          .load(auto_src))
    q = (df.writeStream.format("delta")
         .option("checkpointLocation", auto_ckpt)
         .trigger(availableNow=True).toTable(auto_target))
    q.awaitTermination()
run_auto()

# COMMAND ----------

# Cell 8 — handle an unexpected column
put_events("auto", "batch_02.json", [
    {"order_id": 103, "amount": 550,
     "currency": "INR"}
])
run_auto()
display(spark.table(auto_target).orderBy("order_id"))
print(spark.table(auto_target).count())

# COMMAND ----------

# Cell 9 — demonstrate retry-safe Delta MERGE
merge_target = table("merge_orders")
spark.sql(f"CREATE TABLE {merge_target} "
          "(order_id BIGINT, amount BIGINT) USING DELTA")
spark.createDataFrame([(101, 250), (102, 400)],
                      order_schema).createOrReplaceTempView("incoming_orders")

def merge_orders():
    spark.sql(f"""MERGE INTO {merge_target} t
      USING incoming_orders s ON t.order_id = s.order_id
      WHEN MATCHED THEN UPDATE SET t.amount = s.amount
      WHEN NOT MATCHED THEN INSERT *""")

merge_orders()
merge_orders()
print(spark.table(merge_target).count())

# COMMAND ----------

# Cell 10 — simulate a paginated API
pages = {
    None: {"data": [{"order_id": 201, "amount": 100},
                    {"order_id": 202, "amount": 200}],
           "next_cursor": "p2"},
    "p2": {"data": [{"order_id": 203, "amount": 300}],
           "next_cursor": None}
}

def fetch_page(cursor):
    return pages[cursor]

print(fetch_page(None))

# COMMAND ----------

# Cell 11 — extract pages and land raw files
cursor, seen, count, filenames = None, set(), 0, []
while True:
    if cursor in seen:
        raise RuntimeError("Repeated pagination cursor")
    seen.add(cursor)
    page = fetch_page(cursor)
    name = f"page_{len(filenames)+1:03}.json"
    api_src = put_events("api_raw", name, page["data"])
    filenames.append(name)
    count += len(page["data"])
    cursor = page["next_cursor"]
    if cursor is None:
        break
print(f"pages={len(filenames)}, rows={count}")

# COMMAND ----------

# Cell 12 — publish the manifest
manifest = {"run_id": run, "source": "orders_api",
            "files": filenames, "expected_rows": count,
            "status": "COMPLETE"}
meta_dir = f"{root}/manifests"
dbutils.fs.mkdirs(meta_dir)
manifest_path = f"{meta_dir}/orders.json"
dbutils.fs.put(manifest_path, json.dumps(manifest), True)
print(json.dumps(manifest, indent=2))

# COMMAND ----------

# Cell 13 — validate manifest and promote
m = json.loads(dbutils.fs.head(manifest_path))
actual_files = sorted(f.name for f in dbutils.fs.ls(api_src))
assert m["status"] == "COMPLETE"
assert actual_files == sorted(m["files"]), "File mismatch"
raw = (spark.read.schema(order_schema).option("mode", "FAILFAST")
       .json([f"{api_src}/{f}" for f in m["files"]]))
assert raw.count() == m["expected_rows"], "Count mismatch"
assert raw.filter("order_id IS NULL OR amount IS NULL").count() == 0
assert raw.select("order_id").distinct().count() == raw.count()
raw.createOrReplaceTempView("incoming_orders")
merge_orders()
print("Validated and promoted:", raw.count())

# COMMAND ----------

# Cell 14 — bounded incremental extraction
cursor_table = table("cursor_state")
spark.sql(f"CREATE TABLE {cursor_table} (last_id BIGINT) USING DELTA")
spark.sql(f"INSERT INTO {cursor_table} VALUES (100)")
changes = spark.createDataFrame([
    (101, 301, 900), (120, 302, 800), (151, 303, 700)
], "log_id LONG, order_id LONG, amount LONG")
last_id = spark.table(cursor_table).first()[0]
upper = 150  # captured from source at run start
batch = changes.filter((F.col("log_id") > last_id) &
                       (F.col("log_id") <= upper))
display(batch.orderBy("log_id"))

# COMMAND ----------

# Cell 15 — commit after successful write
from pyspark.sql.window import Window
w = Window.partitionBy("order_id").orderBy(F.desc("log_id"))
latest = (batch.withColumn("rn", F.row_number().over(w))
          .filter("rn = 1").select("order_id", "amount"))
latest.createOrReplaceTempView("incoming_orders")
merge_orders()  # raises on failure; cursor remains unchanged
spark.sql(f"UPDATE {cursor_table} SET last_id = {upper}")
print(spark.table(cursor_table).first()[0])
print(spark.table(merge_target).count())
Displaying Module_5_Ingestion_Labs.py.
