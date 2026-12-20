# Databricks notebook source
# MAGIC %md
# MAGIC # silver/remittance_edi820 — parse EDI 820 → `silver.remittance_lines`
# MAGIC ```
# MAGIC ST*820*0003~                         <- start of one payment
# MAGIC TRN*1*021000052590946~               <- trace number (links to payments.channel_ref)
# MAGIC RMR*IV*INV-100284**1271.26*1271.26~  <- invoice line 1
# MAGIC ADX*-40.47*FRT~                      <- adjustment for the line above (optional)
# MAGIC RMR*IV*INV-100313**1077.07*1077.07~  <- invoice line 2
# MAGIC SE*11*0003~                          <- end of that payment
# MAGIC ```
# MAGIC RMR lines don't carry the trace number: we know their payment from their POSITION.
# MAGIC Run AFTER silver/payments.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

create_remittance_table()

# 1. whole file -> ordered segments (posexplode keeps the position)
segs = (spark.table(f"{CATALOG}.bronze.edi820")
    .select("_source_file",
            F.posexplode(F.split(F.regexp_replace("value", r"[\r\n]", ""), "~"))
             .alias("pos", "seg"))
    .filter(F.trim("seg") != "")
    .withColumn("p", F.split("seg", r"\*"))
    .withColumn("seg_id", F.expr("try_element_at(p, 1)")))

# 2. which payment? running count of ST in the file -> 1,1,1,2,2,2...
w_file = Window.partitionBy("_source_file").orderBy("pos")
segs = segs.withColumn("tx_no",
        F.sum(F.when(F.col("seg_id") == "ST", 1).otherwise(0)).over(w_file))

# 3. which invoice line? running count of RMR inside the payment (ADX inherits the RMR before it)
w_tx = Window.partitionBy("_source_file", "tx_no").orderBy("pos")
segs = segs.withColumn("line_seq",
        F.sum(F.when(F.col("seg_id") == "RMR", 1).otherwise(0)).over(w_tx))

# COMMAND ----------

# 4. pick out TRN, RMR, ADX
trn = (segs.filter("seg_id = 'TRN'")
       .select("_source_file", "tx_no", F.expr("try_element_at(p, 3)").alias("payment_ref")))

rmr = (segs.filter("seg_id = 'RMR'")
       .select("_source_file", "tx_no", "line_seq",
               F.expr("try_element_at(p, 2)").alias("ref_qualifier"),
               F.trim(F.expr("try_element_at(p, 3)")).alias("invoice_ref"),
               F.expr("try_cast(try_element_at(p, 5) AS DECIMAL(18,2))").alias("paid_amount"),
               F.expr("try_cast(try_element_at(p, 6) AS DECIMAL(18,2))").alias("invoice_amount_stated"),
               F.expr("try_cast(try_element_at(p, 7) AS DECIMAL(18,2))").alias("discount_amount"),
               F.col("seg").alias("payment_related_info")))

adx = (segs.filter("seg_id = 'ADX'")
       .select("_source_file", "tx_no", "line_seq",
               F.expr("try_cast(try_element_at(p, 2) AS DECIMAL(18,2))").alias("adjustment_amount"),
               F.expr("try_element_at(p, 3)").alias("adjustment_reason")))

# 5. invoice line + its payment's trace number + its adjustment
lines = (rmr.join(trn, ["_source_file", "tx_no"])
            .join(adx, ["_source_file", "tx_no", "line_seq"], "left"))

# 6. link to the cleaned payment
payments = spark.table(f"{CATALOG}.silver.payments").select(
    "payment_id", "client_id", F.col("channel_ref").alias("payment_ref"))

remit = (lines.join(payments, "payment_ref", "left")
    .select(
        F.lit("EDI820").alias("remit_source"),
        "payment_ref",
        F.col("line_seq").cast("int").alias("line_seq"),
        "payment_id", "client_id", "ref_qualifier", "invoice_ref",
        "paid_amount", "invoice_amount_stated", "discount_amount",
        "adjustment_amount", "adjustment_reason",
        "payment_related_info", "_source_file",
        F.current_timestamp().alias("_silver_ts")))

merge_remittance(remit)

r = spark.table(f"{CATALOG}.silver.remittance_lines").filter("remit_source = 'EDI820'")
print("EDI lines           :", r.count())
print("linked to a payment :", r.filter("payment_id IS NOT NULL").count())
print("with adjustment     :", r.filter("adjustment_amount IS NOT NULL").count())
print("with discount       :", r.filter("discount_amount IS NOT NULL").count())
