# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # silver/run_silver — run ANY Silver entity incrementally
# MAGIC Set the **entity** widget (or pass it from a Job task):
# MAGIC `payments` · `invoices` · `invoice_changes` · `remittance_ach` · `remittance_edi820`

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

# MAGIC %run ../common/silver_framework

# COMMAND ----------

dbutils.widgets.dropdown("entity", "payments", list(ENTITIES.keys()))
entity = dbutils.widgets.get("entity")
print(f"Running silver entity: {entity}")

# COMMAND ----------

run_incremental(entity)
