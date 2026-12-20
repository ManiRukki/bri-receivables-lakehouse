# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup — create the catalog, schemas and volumes (run once per environment)
# MAGIC Mirrors the BRI layout: one catalog, one schema per layer.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# Catalog: on some workspaces you may not be allowed to create one.
# If this fails, set the "catalog" widget to an existing catalog (e.g. "workspace").
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
except Exception as e:
    print(f"Could not create catalog {CATALOG} ({e}). Using it only if it already exists.")

for schema, comment in [
    ("landing", "Raw files exactly as received"),
    ("bronze",  "Append-only copy of landing + audit columns"),
    ("silver",  "Cleaned, typed, deduplicated, merged"),
    ("gold",    "Business-ready: matching, exceptions, summaries"),
    ("gov",     "Security: row filters, masks, access mapping"),
    ("ops",     "Checkpoints and pipeline housekeeping"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.raw")        # raw files go here
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.ops.checkpoints")    # Auto Loader memory

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Next:** Catalog → `bri_dev` → `landing` → `raw` → *Upload to this volume*.
# MAGIC Keep this layout:
# MAGIC ```
# MAGIC raw/payments/dt=.../*.jsonl
# MAGIC raw/invoices/dt=.../*.csv
# MAGIC raw/invoice_changes/dt=.../*.csv
# MAGIC raw/remittance/ach_addenda/dt=.../*.csv
# MAGIC raw/remittance/edi820/dt=.../*.edi
# MAGIC ```
