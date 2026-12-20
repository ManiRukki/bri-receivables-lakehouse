# Databricks notebook source
# MAGIC %md
# MAGIC # bronze/ach_addenda — ACH CCD+ remittance lines (CSV) → `bronze.ach_addenda`
# MAGIC Auto Loader keeps every column as TEXT, so `trace_number` keeps its leading zero
# MAGIC (`021000...`) and still matches `payments.channel_ref`.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

ingest_to_bronze("ach_addenda", "remittance/ach_addenda", "csv", {"header": "true"})
