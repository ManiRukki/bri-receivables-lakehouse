# Databricks notebook source
# MAGIC %md
# MAGIC # silver/remittance_ach — parse ACH CCD+ addenda → `silver.remittance_lines`
# MAGIC `RMR*IV*KI-700273**1730.82\` → invoice `KI-700273`, paid `1730.82`
# MAGIC
# MAGIC | position | meaning |
# MAGIC |---|---|
# MAGIC | 2 | qualifier (IV = invoice) |
# MAGIC | 3 | invoice number |
# MAGIC | 5 | amount paid |
# MAGIC | 6 | original invoice amount (sometimes) |
# MAGIC | 7 | discount taken (sometimes) |
# MAGIC
# MAGIC Run AFTER silver/payments (needs it to link `trace_number` → payment).

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

create_remittance_table()

parsed = (spark.table(f"{CATALOG}.bronze.ach_addenda")
    # remove trailing "\" then split on "*"
    .withColumn("parts", F.split(F.regexp_replace("payment_related_info", r"\\$", ""), r"\*"))
    # try_element_at -> null instead of an error when a field is missing
    .withColumn("ref_qualifier", F.expr("try_element_at(parts, 2)"))
    .withColumn("invoice_ref",   F.trim(F.expr("try_element_at(parts, 3)")))
    .withColumn("paid_amount",   F.expr("try_cast(try_element_at(parts, 5) AS DECIMAL(18,2))"))
    .withColumn("invoice_amount_stated",
                F.expr("try_cast(try_element_at(parts, 6) AS DECIMAL(18,2))"))
    .withColumn("discount_amount",
                F.expr("try_cast(try_element_at(parts, 7) AS DECIMAL(18,2))")))

payments = spark.table(f"{CATALOG}.silver.payments").select(
    "payment_id", "client_id", F.col("channel_ref").alias("trace_number"))

remit = (parsed.join(payments, "trace_number", "left")     # LEFT: keep lines even if no payment yet
    .select(
        F.lit("ACH_CCD").alias("remit_source"),
        F.col("trace_number").alias("payment_ref"),
        F.col("addenda_seq").cast("int").alias("line_seq"),
        "payment_id", "client_id", "ref_qualifier", "invoice_ref",
        "paid_amount", "invoice_amount_stated", "discount_amount",
        F.lit(None).cast("decimal(18,2)").alias("adjustment_amount"),   # ACH has none
        F.lit(None).cast("string").alias("adjustment_reason"),
        "payment_related_info", "_source_file",
        F.current_timestamp().alias("_silver_ts")))

merge_remittance(remit)

r = spark.table(f"{CATALOG}.silver.remittance_lines").filter("remit_source = 'ACH_CCD'")
print("ACH lines           :", r.count())
print("linked to a payment :", r.filter("payment_id IS NOT NULL").count())
print("with discount       :", r.filter("discount_amount IS NOT NULL").count())
