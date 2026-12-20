# Databricks notebook source
# MAGIC %md
# MAGIC # bronze/invoice_changes — corrections & cancellations (CSV) → `bronze.invoice_changes`

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

ingest_to_bronze("invoice_changes", "invoice_changes", "csv", {"header": "true"})
