# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # gov/test_security — see the security work with ONE user
# MAGIC You only have one login, so we "become" a C01 client user by changing YOUR row in
# MAGIC `gov.client_access`, query, then restore. **Don't run the pipeline while restricted.**

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

C = CATALOG
me = spark.sql("SELECT current_user()").first()[0]

def show(title):
    print(f"\n===== {title} =====")
    display(spark.sql(f"""
      SELECT client_id, COUNT(*) AS payments, SUM(amount) AS cash
      FROM {C}.gold.payment_outcomes GROUP BY client_id ORDER BY client_id"""))
    display(spark.sql(f"""
      SELECT client_id, payment_id, payer_name, payer_account, channel_ref, amount, result
      FROM {C}.gold.payment_outcomes ORDER BY payment_id LIMIT 5"""))

# COMMAND ----------

# A) As the pipeline / engineer: all 5 clients, real values
show("ENGINEER: all clients, unmasked")

# COMMAND ----------

# B) Become a C01 client user: only C01, no sensitive data
spark.sql(f"UPDATE {C}.gov.client_access SET client_id = 'C01', can_see_pii = false WHERE principal = '{me}'")
try:
    show("C01 CLIENT USER: only C01, masked")
    print("invoice_status rows visible:",
          spark.table(f"{C}.gold.invoice_status").count(), "(only C01's invoices)")
finally:
    # C) ALWAYS restore, even if a query fails
    spark.sql(f"UPDATE {C}.gov.client_access SET client_id = '*', can_see_pii = true WHERE principal = '{me}'")
    print("\nrestored: you see all clients again")

# COMMAND ----------

# D) Audit: who has which access (in production: also system.access.audit for who READ what)
display(spark.table(f"{C}.gov.client_access"))
