# Databricks notebook source
# STEP 3: Prove that Silver is right. Run this after the pipeline finishes.

CATALOG = "bri_dev"
SCHEMA = "receivables_practice"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_customer_events"
SILVER = f"{CATALOG}.{SCHEMA}.silver_customers"
ANSWER_KEY = f"/Volumes/{CATALOG}/{SCHEMA}/landing/customer_feed/answer_key"

# COMMAND ----------

# Check 1: did every event reach Bronze?
bronze = spark.table(BRONZE)
print("Bronze rows    :", bronze.count(), "(expect 212, duplicates included)")
print("Distinct events:", bronze.select("event_id").distinct().count(), "(expect 200)")

# COMMAND ----------

# Check 2: does Silver match the answer key, row by row?
cols = ["customer_id", "customer_name", "city", "status"]
silver = spark.table(SILVER).select(cols)
expected = spark.read.json(ANSWER_KEY).select(cols)

missing_or_wrong = expected.exceptAll(silver).count()
extra_or_wrong = silver.exceptAll(expected).count()

print("Silver rows           :", silver.count(), "(expect 38)")
print("Expected but not found:", missing_or_wrong)
print("Found but not expected:", extra_or_wrong)
print("RESULT:", "PASS" if missing_or_wrong == 0 and extra_or_wrong == 0 else "FAIL")

# COMMAND ----------

# Check 3: trace one customer. C0039 is deleted in the source,
# so you should see its events in Bronze and no row in Silver.
CUSTOMER = "C0039"

(bronze.filter(bronze.customer_id == CUSTOMER)
    .select("seq", "op", "city", "status", "event_id", "source_file")
    .orderBy("seq")
    .show(50, truncate=False))

print("Rows in Silver:", silver.filter(silver.customer_id == CUSTOMER).count(), "(expect 0)")
