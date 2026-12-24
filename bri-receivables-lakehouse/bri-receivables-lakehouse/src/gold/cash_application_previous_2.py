# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # gold/cash_application — match payments to invoices
# MAGIC Inputs : `silver.payments`, `silver.remittance_lines`, `silver.invoices`
# MAGIC Outputs: `gold.cash_applications` (one row per remittance line → invoice)
# MAGIC          `gold.payment_outcomes`  (one row per payment: MATCHED / EXCEPTION:... / AWAITING_REMITTANCE)
# MAGIC
# MAGIC | Rule | Result |
# MAGIC |---|---|
# MAGIC | invoice number not found for this client | EXCEPTION:UNKNOWN_INVOICE_REF |
# MAGIC | discount taken within the discount window (e.g. 2/10 → 10 days; weekend → next Monday) | MATCHED (discount) |
# MAGIC | discount taken after the window | EXCEPTION:DISCOUNT_AFTER_TERMS |
# MAGIC | paid = open amount | MATCHED (full) |
# MAGIC | paid < open, shortfall ≤ 10% of invoice | EXCEPTION:SHORT_PAY (deduction) |
# MAGIC | paid < open, shortfall > 10% | MATCHED (partial instalment) |
# MAGIC | paid > open | EXCEPTION:OVERPAY (extra = unapplied cash) |

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

SHORT_PAY_TOLERANCE = 0.10      # shortfall up to 10% of the invoice = deduction (exception)

pay = spark.table(f"{CATALOG}.silver.payments")
inv = spark.table(f"{CATALOG}.silver.invoices")
rem = (spark.table(f"{CATALOG}.silver.remittance_lines")
       .filter("payment_id IS NOT NULL"))                  # only lines linked to a clean payment

# COMMAND ----------

# 1. Each remittance line + its payment's date + the invoice it names (same client only!)
lines = (rem.alias("r")
    .join(pay.select("payment_id", "value_date", "received_ts").alias("p"), "payment_id")
    .join(inv.select("client_id", F.col("invoice_no").alias("invoice_ref"),
                     "invoice_amount", "invoice_date", "terms",
                     F.col("status").alias("invoice_status")).alias("i"),
          ["client_id", "invoice_ref"], "left"))           # LEFT: keep lines whose invoice doesn't exist

# 2. Open amount BEFORE this payment: invoice minus what earlier payments already paid
#    (handles instalments: payment 2 of 2 only needs the remainder)
w_inv = (Window.partitionBy("client_id", "invoice_ref")
         .orderBy("received_ts", "payment_id", "line_seq")
         .rowsBetween(Window.unboundedPreceding, -1))
lines = (lines
    .withColumn("paid_before", F.coalesce(F.sum(F.col("paid_amount") + F.coalesce("discount_amount", F.lit(0)))
                                          .over(w_inv), F.lit(0)))
    .withColumn("open_before", F.col("invoice_amount") - F.col("paid_before"))
    .withColumn("days_to_pay", F.datediff("value_date", "invoice_date"))
    # discount window from terms like "2/10 NET30" -> 10 days
    .withColumn("disc_days", F.expr("try_cast(regexp_extract(terms, '^[0-9.]+/([0-9]+)', 1) AS INT)"))
    # discount deadline; if it falls on a weekend, the next Monday still counts
    .withColumn("disc_deadline", F.date_add("invoice_date", F.col("disc_days")))
    .withColumn("disc_deadline",
        F.when(F.dayofweek("disc_deadline") == 7, F.date_add("disc_deadline", 2))   # Saturday
         .when(F.dayofweek("disc_deadline") == 1, F.date_add("disc_deadline", 1))   # Sunday
         .otherwise(F.col("disc_deadline"))))

# 3. Line result
shortfall = F.col("open_before") - F.col("paid_amount")
lines = lines.withColumn("line_result",
    F.when(F.col("invoice_amount").isNull(), "EXCEPTION:UNKNOWN_INVOICE_REF")
     .when(F.col("invoice_status") == "CANCELLED", "EXCEPTION:INVOICE_CANCELLED")
     .when(F.col("discount_amount").isNotNull() &
           (F.col("disc_deadline").isNull() | (F.col("value_date") > F.col("disc_deadline"))),
           "EXCEPTION:DISCOUNT_AFTER_TERMS")
     .when(F.col("discount_amount").isNotNull(), "MATCHED_DISCOUNT")
     .when(F.col("paid_amount") == F.col("open_before"), "MATCHED")
     .when(F.col("paid_amount") > F.col("open_before"), "EXCEPTION:OVERPAY")
     .when(shortfall <= F.col("invoice_amount") * SHORT_PAY_TOLERANCE, "EXCEPTION:SHORT_PAY")
     .otherwise("MATCHED_PARTIAL"))

# 4. How much cash goes onto the invoice, how much stays unapplied
lines = (lines
    .withColumn("applied_amount",
        F.when(F.col("invoice_amount").isNull() | (F.col("invoice_status") == "CANCELLED"), F.lit(0))
         .otherwise(F.least("paid_amount", "open_before")).cast("decimal(18,2)"))
    .withColumn("unapplied_amount", (F.col("paid_amount") - F.col("applied_amount")).cast("decimal(18,2)")))

cash_applications = lines.select(
    "client_id", "payment_id", "remit_source", "line_seq",
    F.col("invoice_ref").alias("invoice_no"), "paid_amount", "applied_amount",
    "unapplied_amount", F.coalesce("discount_amount", F.lit(0)).cast("decimal(18,2)").alias("discount_taken"),
    "adjustment_amount", "adjustment_reason", "line_result",
    F.current_timestamp().alias("_gold_ts"))

# COMMAND ----------

# 5. One outcome per payment. Worst line wins (any exception -> payment is an exception)
priority = (F.when(F.col("line_result") == "EXCEPTION:UNKNOWN_INVOICE_REF", 1)
             .when(F.col("line_result") == "EXCEPTION:INVOICE_CANCELLED", 2)
             .when(F.col("line_result") == "EXCEPTION:DISCOUNT_AFTER_TERMS", 3)
             .when(F.col("line_result") == "EXCEPTION:SHORT_PAY", 4)
             .when(F.col("line_result") == "EXCEPTION:OVERPAY", 5)
             .otherwise(9))

per_payment = (cash_applications
    .withColumn("prio", priority)
    .groupBy("client_id", "payment_id")
    .agg(F.sum("applied_amount").alias("applied_total"),
         F.sum("discount_taken").alias("discount_total"),
         F.count("*").alias("invoice_lines"),
         F.min(F.struct("prio", "line_result")).getField("line_result").alias("worst_line")))

payment_outcomes = (pay.select("client_id", "payment_id", "channel", "amount", "currency", "value_date")
    .join(per_payment, ["client_id", "payment_id"], "left")
    .withColumn("applied_total", F.coalesce("applied_total", F.lit(0)).cast("decimal(18,2)"))
    .withColumn("unapplied_total", (F.col("amount") - F.col("applied_total")).cast("decimal(18,2)"))
    .withColumn("result",
        F.when(F.col("worst_line").isNull(), "AWAITING_REMITTANCE")      # no remittance loaded yet
         .when(F.col("worst_line").startswith("EXCEPTION"), F.col("worst_line"))
         .otherwise("MATCHED"))
    .drop("worst_line")
    .withColumn("_gold_ts", F.current_timestamp()))

# COMMAND ----------

# 6. Save with MERGE (never a blind overwrite):
#    insert new, update changed, delete rows that no longer exist in the recomputed result
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")

def merge_gold(df, table, keys, compare_cols):
    full = f"{CATALOG}.gold.{table}"
    if not spark.catalog.tableExists(full):
        df.limit(0).write.saveAsTable(full)
    df.createOrReplaceTempView("src_gold")
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in compare_cols)
    spark.sql(f"""
      MERGE INTO {full} AS t USING src_gold AS s ON {on}
      WHEN MATCHED AND ({changed}) THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
      WHEN NOT MATCHED BY SOURCE THEN DELETE
    """)
    print(f"{full}: {spark.table(full).count()} rows")

merge_gold(cash_applications, "cash_applications",
           ["remit_source", "payment_id", "line_seq"],
           ["invoice_no", "applied_amount", "unapplied_amount", "line_result"])
merge_gold(payment_outcomes, "payment_outcomes",
           ["payment_id"],
           ["applied_total", "unapplied_total", "result"])

display(spark.table(f"{CATALOG}.gold.payment_outcomes").groupBy("result").count().orderBy(F.desc("count")))
