# Databricks notebook source
# MAGIC %md
# MAGIC # silver/payments — clean, deduplicate, quarantine, MERGE
# MAGIC `bronze.payments` → `silver.payments` + `silver.payments_quarantine`

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

# Tables are created ONCE with an explicit schema (clear contract for downstream users)
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {CATALOG}.silver.payments (
    payment_id STRING, client_id STRING, channel STRING, ach_sec_code STRING,
    channel_ref STRING, payer_name STRING, payer_account STRING,
    amount DECIMAL(18,2), currency STRING, received_ts TIMESTAMP, value_date DATE,
    purpose_code STRING, _source_file STRING, _ingest_ts TIMESTAMP, _silver_ts TIMESTAMP)
""")
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {CATALOG}.silver.payments_quarantine (
    payment_id STRING, client_id STRING, channel STRING, amount STRING,
    received_at STRING, dq_issue STRING, _source_file STRING, _quarantined_at TIMESTAMP)
""")

# COMMAND ----------

bronze = spark.table(f"{CATALOG}.bronze.payments")

# purpose_code only exists once a file containing it has landed (schema drift)
if "purpose_code" not in bronze.columns:
    bronze = bronze.withColumn("purpose_code", F.lit(None).cast("string"))

cleaned = (bronze
    # 1. same payment_id = same payment (file re-sent) -> keep one
    .dropDuplicates(["payment_id"])
    # 2. amount text -> number; "$1,234.56" -> 1234.56 ; "N/A" -> null (no crash)
    .withColumn("amount_num",
        F.expr("try_cast(regexp_replace(amount, '[$,]', '') AS DECIMAL(18,2))"))
    # 3. three date styles -> one timestamp (first format that works wins)
    .withColumn("received_ts", F.coalesce(
        F.expr("try_to_timestamp(received_at, \"yyyy-MM-dd'T'HH:mm:ss'Z'\")"),  # ACH
        F.expr("try_to_timestamp(received_at, 'yyyy-MM-dd HH:mm:ss')"),         # WIRE
        F.expr("try_to_timestamp(received_at, 'MM/dd/yyyy HH:mm')")))           # CHECK
    # 4. tidy text
    .withColumn("channel", F.upper(F.trim("channel")))
    .withColumn("payer_name", F.trim(F.regexp_replace("payer_name", r"\s+", " ")))
    # 5. label bad rows (never drop silently)
    .withColumn("dq_issue", F.when(F.col("amount_num").isNull(), "BAD_AMOUNT")
                             .when(F.col("received_ts").isNull(), "BAD_DATE")))

good = cleaned.filter("dq_issue IS NULL")
bad  = cleaned.filter("dq_issue IS NOT NULL")

# COMMAND ----------

# Good rows -> silver.payments (MERGE = safe to rerun, no duplicates)
good.select(
    "payment_id", "client_id", "channel", "ach_sec_code", "channel_ref",
    "payer_name", "payer_account",
    F.col("amount_num").alias("amount"), "currency", "received_ts",
    F.to_date("value_date").alias("value_date"),
    "purpose_code", "_source_file", "_ingest_ts",
    F.current_timestamp().alias("_silver_ts")
).createOrReplaceTempView("new_silver")

spark.sql(f"""
  MERGE INTO {CATALOG}.silver.payments AS t
  USING new_silver AS s
    ON t.payment_id = s.payment_id
  WHEN MATCHED AND (t.amount <> s.amount OR t.received_ts <> s.received_ts)
    THEN UPDATE SET *
  WHEN NOT MATCHED
    THEN INSERT *
""")

# Bad rows -> quarantine (also MERGE, so a rerun doesn't add them twice)
bad.select(
    "payment_id", "client_id", "channel", "amount", "received_at", "dq_issue",
    "_source_file", F.current_timestamp().alias("_quarantined_at")
).createOrReplaceTempView("new_bad")

spark.sql(f"""
  MERGE INTO {CATALOG}.silver.payments_quarantine AS t
  USING new_bad AS s
    ON t.payment_id = s.payment_id
  WHEN NOT MATCHED THEN INSERT *
""")

print("silver.payments            :", spark.table(f"{CATALOG}.silver.payments").count())
print("silver.payments_quarantine :", spark.table(f"{CATALOG}.silver.payments_quarantine").count())
