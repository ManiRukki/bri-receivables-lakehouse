# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # gold/invoice_status_and_summary — what's paid, what's open, and does the money add up?
# MAGIC Inputs : `silver.invoices`, `silver.payments`, `gold.cash_applications`, `gold.payment_outcomes`
# MAGIC Outputs: `gold.invoice_status`  (one row per invoice: status, open amount, aging)
# MAGIC          `gold.client_daily_summary` (one row per client per day)
# MAGIC Gate   : reconciliation — the job FAILS if money doesn't add up.
# MAGIC Run AFTER gold/cash_application.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

# MAGIC %run ../common/gold_utils

# COMMAND ----------

inv  = spark.table(f"{CATALOG}.silver.invoices")
pay  = spark.table(f"{CATALOG}.silver.payments")
apps = spark.table(f"{CATALOG}.gold.cash_applications")
outc = spark.table(f"{CATALOG}.gold.payment_outcomes")

# "As of" date = latest value date in the data (not today's clock) → results are reproducible
dbutils.widgets.text("as_of_date", "")
AS_OF = dbutils.widgets.get("as_of_date") or str(pay.agg(F.max("value_date")).first()[0])
print("as of:", AS_OF)

# COMMAND ----------

# 1. Totals per invoice from the matched lines
per_inv = (apps.filter("applied_amount > 0 OR discount_taken > 0")
    .groupBy("client_id", "invoice_no")
    .agg(F.sum("applied_amount").alias("paid_amount"),
         F.sum("discount_taken").alias("discount_amount"),
         F.count("*").alias("payment_lines"),
         F.max(F.col("line_result").isin("EXCEPTION:SHORT_PAY",
                                         "EXCEPTION:DISCOUNT_AFTER_TERMS").cast("int")).alias("has_deduction")))

status = (inv.select("client_id", "invoice_no", "customer_id", "customer_name",
                     "invoice_date", "due_date", "terms", "currency", "invoice_amount",
                     F.col("status").alias("source_status"))
    .join(per_inv, ["client_id", "invoice_no"], "left")
    .withColumn("paid_amount", F.coalesce("paid_amount", F.lit(0)).cast("decimal(18,2)"))
    .withColumn("discount_amount", F.coalesce("discount_amount", F.lit(0)).cast("decimal(18,2)"))
    .withColumn("open_amount",
        F.greatest(F.lit(0), F.col("invoice_amount") - F.col("paid_amount") - F.col("discount_amount"))
         .cast("decimal(18,2)"))
    # 2. Status rules (order matters: first true wins)
    .withColumn("invoice_status",
        F.when(F.col("source_status") == "CANCELLED", "CANCELLED")
         .when((F.col("open_amount") == 0) & (F.col("discount_amount") > 0), "PAID_WITH_DISCOUNT")
         .when(F.col("open_amount") == 0, "PAID")
         .when(F.col("has_deduction") == 1, "SHORT_PAID")            # deduction → needs review
         .when(F.col("paid_amount") > 0, "PARTIALLY_PAID")
         .otherwise("OPEN"))
    # 3. Aging: how late is the unpaid part?
    .withColumn("days_past_due",
        F.when(F.col("invoice_status").isin("OPEN", "PARTIALLY_PAID", "SHORT_PAID"),
               F.greatest(F.lit(0), F.datediff(F.lit(AS_OF), "due_date"))))
    .withColumn("aging_bucket",
        F.when(F.col("days_past_due").isNull(), None)
         .when(F.col("days_past_due") == 0, "CURRENT")
         .when(F.col("days_past_due") <= 30, "1-30")
         .when(F.col("days_past_due") <= 60, "31-60")
         .when(F.col("days_past_due") <= 90, "61-90")
         .otherwise("90+"))
    .withColumn("as_of_date", F.lit(AS_OF).cast("date"))
    .drop("has_deduction")
    .withColumn("_gold_ts", F.current_timestamp()))

merge_gold(status, "invoice_status", ["client_id", "invoice_no"],
           ["invoice_amount", "paid_amount", "discount_amount", "open_amount",
            "invoice_status", "aging_bucket", "as_of_date"])

display(spark.table(f"{CATALOG}.gold.invoice_status").groupBy("invoice_status").count().orderBy(F.desc("count")))

# COMMAND ----------

# 4. Daily summary per client (what the ops team / client portal sees)
summary = (outc
    .groupBy("client_id", "value_date", "currency")
    .agg(F.count("*").alias("payments"),
         F.sum("amount").cast("decimal(18,2)").alias("cash_received"),
         F.sum("applied_total").cast("decimal(18,2)").alias("cash_applied"),
         F.sum("unapplied_total").cast("decimal(18,2)").alias("cash_unapplied"),
         F.sum(F.col("result").startswith("EXCEPTION").cast("int")).alias("exceptions"),
         F.sum((F.col("result") == "AWAITING_REMITTANCE").cast("int")).alias("awaiting_remittance"))
    .withColumn("auto_match_rate",
        F.round(F.col("cash_applied") / F.col("cash_received"), 4))
    .withColumn("_gold_ts", F.current_timestamp()))

merge_gold(summary, "client_daily_summary", ["client_id", "value_date", "currency"],
           ["payments", "cash_received", "cash_applied", "cash_unapplied", "exceptions"])

# COMMAND ----------

# 5. RECONCILIATION GATE — at a bank, if money doesn't add up, stop and alert
from decimal import Decimal

def total(df, col):
    """Exact sum of a money column (Decimal, never float). Empty table → 0."""
    return df.agg(F.sum(col)).first()[0] or Decimal("0")

checks = {
    # every clean payment appears exactly once in Gold
    "payments silver vs gold":
        pay.count() - outc.count(),
    # per payment: received = applied + unapplied
    "payment money balance":
        outc.filter("amount <> applied_total + unapplied_total").count(),
    # applied cash in lines = applied cash on payments
    "lines vs payments applied":
        total(apps, "applied_amount") - total(outc, "applied_total"),
    # no invoice is paid more than its amount
    "invoice overpaid":
        status.filter("paid_amount + discount_amount > invoice_amount").count(),
    # daily summary total = payment outcomes total
    "summary vs payments":
        total(summary, "cash_received") - total(outc, "amount"),
}

for name, diff in checks.items():
    print(f"{'✅' if diff == 0 else '❌'} {name}: {diff}")

broken = [k for k, v in checks.items() if v != 0]
assert not broken, f"RECONCILIATION FAILED: {broken}"     # fails the job task → alert
print("Reconciliation passed.")
