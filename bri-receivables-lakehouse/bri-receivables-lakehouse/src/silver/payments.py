# Databricks notebook source
# MAGIC %md
# MAGIC # silver/payments — clean, deduplicate, quarantine, MERGE
# MAGIC `bronze.payments` → `silver.payments` + `silver.payments_quarantine`

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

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
spark.sql(f"ALTER TABLE {CATALOG}.silver.payments SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

# COMMAND ----------

def process_batch(batch_df, batch_id):
    """Runs once per micro-batch, with ONLY the new bronze rows."""
    if "purpose_code" not in batch_df.columns:
        batch_df = batch_df.withColumn("purpose_code", F.lit(None).cast("string"))

    cleaned = (batch_df
        .dropDuplicates(["payment_id"])                       # duplicates inside this batch
        .withColumn("amount_num",
            F.expr("try_cast(regexp_replace(amount, '[$,]', '') AS DECIMAL(18,2))"))
        .withColumn("received_ts", F.coalesce(
            F.expr("try_to_timestamp(received_at, \"yyyy-MM-dd'T'HH:mm:ss'Z'\")"),
            F.expr("try_to_timestamp(received_at, 'yyyy-MM-dd HH:mm:ss')"),
            F.expr("try_to_timestamp(received_at, 'MM/dd/yyyy HH:mm')")))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn("payer_name", F.trim(F.regexp_replace("payer_name", r"\s+", " ")))
        .withColumn("dq_issue", F.when(F.col("amount_num").isNull(), "BAD_AMOUNT")
                                 .when(F.col("received_ts").isNull(), "BAD_DATE")))

    good = cleaned.filter("dq_issue IS NULL")
    bad  = cleaned.filter("dq_issue IS NOT NULL")

    # use the batch's own Spark session (required inside foreachBatch)
    s = batch_df.sparkSession

    good.select(
        "payment_id", "client_id", "channel", "ach_sec_code", "channel_ref",
        "payer_name", "payer_account",
        F.col("amount_num").alias("amount"), "currency", "received_ts",
        F.to_date("value_date").alias("value_date"),
        "purpose_code", "_source_file", "_ingest_ts",
        F.current_timestamp().alias("_silver_ts")
    ).createOrReplaceTempView("new_silver")

    # duplicates ACROSS batches (re-sent next day) are handled by MERGE
    s.sql(f"""
      MERGE INTO {CATALOG}.silver.payments AS t
      USING new_silver AS src
        ON t.payment_id = src.payment_id
      WHEN MATCHED AND (t.amount <> src.amount OR t.received_ts <> src.received_ts)
        THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
    """)

    bad.select("payment_id", "client_id", "channel", "amount", "received_at", "dq_issue",
               "_source_file", F.current_timestamp().alias("_quarantined_at")
    ).createOrReplaceTempView("new_bad")

    s.sql(f"""
      MERGE INTO {CATALOG}.silver.payments_quarantine AS t
      USING new_bad AS src
        ON t.payment_id = src.payment_id
      WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"batch {batch_id}: {batch_df.count()} new bronze rows -> "
          f"{good.count()} good, {bad.count()} bad")

# COMMAND ----------

(spark.readStream
    .table(f"{CATALOG}.bronze.payments")
 .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", f"{CHECKPOINTS}/silver/payments")
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

print("silver.payments            :", spark.table(f"{CATALOG}.silver.payments").count())
print("silver.payments_quarantine :", spark.table(f"{CATALOG}.silver.payments_quarantine").count())
