# Databricks notebook source
# MAGIC %md
# MAGIC # bronze/payments — raw payment events (JSON) → `bronze.payments`
# MAGIC Kept exactly as received (all text) + `_source_file`, `_ingest_ts`.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

ingest_to_bronze("payments", "payments", "json")
