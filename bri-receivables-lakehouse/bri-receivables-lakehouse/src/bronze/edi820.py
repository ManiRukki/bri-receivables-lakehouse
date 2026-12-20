# Databricks notebook source
# MAGIC %md
# MAGIC # bronze/edi820 — EDI 820 remittance files → `bronze.edi820`
# MAGIC `wholetext = true`: each WHOLE file becomes one row, so segment order is preserved
# MAGIC (order is how we know which invoice lines belong to which payment).

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

ingest_to_bronze("edi820", "remittance/edi820", "text", {"wholetext": "true"})
