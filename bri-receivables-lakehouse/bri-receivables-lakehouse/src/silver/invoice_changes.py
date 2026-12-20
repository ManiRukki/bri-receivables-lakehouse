# Databricks notebook source
# MAGIC %md
# MAGIC # silver/invoice_changes — apply corrections & cancellations (MERGE UPDATE)
# MAGIC `bronze.invoice_changes` → updates rows in `silver.invoices`. Run AFTER silver/invoices.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

changes = (spark.table(f"{CATALOG}.bronze.invoice_changes")
    .withColumn("changed_at", F.expr("try_to_timestamp(changed_at, 'yyyy-MM-dd HH:mm:ss')"))
    .withColumn("new_amount", F.expr("try_cast(new_amount AS DECIMAL(18,2))"))
    # one invoice changed several times -> keep only the LATEST change
    .withColumn("rn", F.row_number().over(
        Window.partitionBy("client_id", "invoice_no").orderBy(F.desc("changed_at"))))
    .filter("rn = 1").drop("rn"))

changes.createOrReplaceTempView("inv_changes")

# Apply only if newer than what's already applied -> rerun-safe, late data can't undo newer data
spark.sql(f"""
  MERGE INTO {CATALOG}.silver.invoices AS t
  USING inv_changes AS s
    ON t.client_id = s.client_id AND t.invoice_no = s.invoice_no
  WHEN MATCHED AND (t.last_changed_at IS NULL OR s.changed_at > t.last_changed_at)
    THEN UPDATE SET
      t.invoice_amount  = COALESCE(s.new_amount, t.invoice_amount),  -- CANCEL has no new amount
      t.status          = s.new_status,
      t.change_type     = s.change_type,
      t.last_changed_at = s.changed_at,
      t._silver_ts      = current_timestamp()
""")

display(spark.table(f"{CATALOG}.silver.invoices")
        .groupBy("status", "change_type").count().orderBy("status"))
