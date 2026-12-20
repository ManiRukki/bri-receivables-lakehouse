# Databricks notebook source
# MAGIC %md
# MAGIC # silver/invoices — standardise each client's format, MERGE
# MAGIC `bronze.invoices` → `silver.invoices`
# MAGIC
# MAGIC | client | date format |
# MAGIC |---|---|
# MAGIC | C01, C03 | yyyy-MM-dd |
# MAGIC | C02 | MM/dd/yyyy |
# MAGIC | C04 | dd-MMM-yyyy |
# MAGIC | C05 | yyyyMMdd |

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {CATALOG}.silver.invoices (
    client_id STRING, invoice_no STRING, customer_id STRING, customer_name STRING,
    po_number STRING, invoice_date DATE, due_date DATE, terms STRING, currency STRING,
    invoice_amount DECIMAL(18,2), status STRING, _source_file STRING, _silver_ts TIMESTAMP,
    last_changed_at TIMESTAMP,   -- set by silver/invoice_changes
    change_type STRING)          -- set by silver/invoice_changes
""")

# COMMAND ----------

DATE_FORMATS = ["yyyy-MM-dd", "MM/dd/yyyy", "dd-MMM-yyyy", "yyyyMMdd"]

inv = (spark.table(f"{CATALOG}.bronze.invoices")
    .dropDuplicates(["client_id", "invoice_no"])          # invoice no. is unique only WITHIN a client
    .select(
        "client_id",
        F.trim("invoice_no").alias("invoice_no"),
        "customer_id",
        F.trim("customer_name").alias("customer_name"),
        "po_number",
        parse_date_multi("invoice_date", DATE_FORMATS).alias("invoice_date"),
        parse_date_multi("due_date", DATE_FORMATS).alias("due_date"),
        "terms", "currency",
        F.expr("try_cast(amount AS DECIMAL(18,2))").alias("invoice_amount"),
        F.upper("status").alias("status"),
        "_source_file",
        F.current_timestamp().alias("_silver_ts"),
        F.lit(None).cast("timestamp").alias("last_changed_at"),
        F.lit(None).cast("string").alias("change_type")))

inv.createOrReplaceTempView("new_invoices")

# Update only invoices the change feed has NOT touched -> this feed can never
# revert a correction/cancellation applied by silver/invoice_changes.
spark.sql(f"""
  MERGE INTO {CATALOG}.silver.invoices AS t
  USING new_invoices AS s
    ON t.client_id = s.client_id AND t.invoice_no = s.invoice_no
  WHEN MATCHED AND t.last_changed_at IS NULL AND t.invoice_amount <> s.invoice_amount
    THEN UPDATE SET *
  WHEN NOT MATCHED
    THEN INSERT *
""")

t = spark.table(f"{CATALOG}.silver.invoices")
print("silver.invoices :", t.count())
print("bad dates       :", t.filter("invoice_date IS NULL OR due_date IS NULL").count())
