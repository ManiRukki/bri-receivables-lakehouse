# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# STEP 3: Prove that Silver is right. Run this after the pipeline finishes.

CATALOG = "bri_dev"
SCHEMA = "receivables_practice"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_customer_events"
SILVER = f"{CATALOG}.{SCHEMA}.silver_customers"
FEED = f"/Volumes/{CATALOG}/{SCHEMA}/landing/customer_feed"
EVENTS = f"{FEED}/events"
ANSWER_KEY = f"{FEED}/answer_key"

# COMMAND ----------

# Check 1: did every event reach Bronze? Compare the files with the table.
files = spark.read.json(EVENTS)
bronze = spark.table(BRONZE)

file_rows, bronze_rows = files.count(), bronze.count()
file_events = files.select("event_id").distinct().count()
bronze_events = bronze.select("event_id").distinct().count()

print("Rows in files  :", file_rows, "| rows in Bronze  :", bronze_rows)
print("Events in files:", file_events, "| events in Bronze:", bronze_events)
print("BRONZE:", "PASS" if file_rows == bronze_rows and file_events == bronze_events else "FAIL")

# COMMAND ----------

# Check 2: does Silver match the answer key, row by row?
cols = ["customer_id", "customer_name", "city", "status"]
silver = spark.table(SILVER).select(cols)
expected = spark.read.json(ANSWER_KEY).select(cols)

missing_or_wrong = expected.exceptAll(silver).count()
extra_or_wrong = silver.exceptAll(expected).count()

print("Silver rows           :", silver.count(), "| answer key rows:", expected.count())
print("Expected but not found:", missing_or_wrong)
print("Found but not expected:", extra_or_wrong)
print("SILVER:", "PASS" if missing_or_wrong == 0 and extra_or_wrong == 0 else "FAIL")

# COMMAND ----------

# Check 3: trace one deleted customer from Bronze to Silver.
# It should have a "D" event in Bronze and no row in Silver.
CUSTOMER = bronze.filter("op = 'D'").orderBy("customer_id").first()["customer_id"]
print("Tracing:", CUSTOMER)

(bronze.filter(bronze.customer_id == CUSTOMER)
    .select("seq", "op", "city", "status", "event_id", "source_file")
    .orderBy("seq")
    .show(50, truncate=False))

print("Rows in Silver:", silver.filter(silver.customer_id == CUSTOMER).count(), "(expect 0)")
