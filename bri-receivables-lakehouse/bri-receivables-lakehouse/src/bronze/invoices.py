# Databricks notebook source
# MAGIC %md
# MAGIC # bronze/invoices — open-item extracts (CSV, one file per client per day) → `bronze.invoices`

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

ingest_to_bronze("invoices", "invoices", "csv", {"header": "true"})
