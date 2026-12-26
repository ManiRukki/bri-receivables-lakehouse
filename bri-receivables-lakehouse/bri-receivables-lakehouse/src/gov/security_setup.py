# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # gov/security_setup — multi-tenant security on the Gold tables
# MAGIC 1. **Access table** `gov.client_access`: who may see which client (and sensitive columns)
# MAGIC 2. **Row filter** `gov.client_filter`: every Gold query returns only the caller's clients
# MAGIC 3. **Column masks** `gov.mask_ref`, `gov.mask_name`: bank references / payer names hidden unless allowed
# MAGIC 4. **Grants**: consumers may read Gold only — never Bronze/Silver
# MAGIC
# MAGIC Safe to re-run (CREATE OR REPLACE / IF NOT EXISTS). Run AFTER the Gold notebooks.
# MAGIC ⚠️ The pipeline identity must keep `client_id = '*'` — see the note in step 5.

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

C = CATALOG
GOLD_TABLES = ["cash_applications", "payment_outcomes", "invoice_status", "client_daily_summary"]
me = spark.sql("SELECT current_user()").first()[0]
print("current user:", me)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C}.gov")

# 1. Access table: one row per (person or group, client). '*' = all clients.
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {C}.gov.client_access (
    principal   STRING  COMMENT 'user email (or group name)',
    client_id   STRING  COMMENT 'client this principal may see; * = all clients',
    can_see_pii BOOLEAN COMMENT 'may see unmasked sensitive columns'
  )
""")

# Seed: YOU (the pipeline runs as you) = all clients + sensitive data
spark.sql(f"""
  MERGE INTO {C}.gov.client_access t
  USING (SELECT '{me}' AS principal, '*' AS client_id, true AS can_see_pii) s
    ON t.principal = s.principal
  WHEN NOT MATCHED THEN INSERT *
""")
display(spark.table(f"{C}.gov.client_access"))

# COMMAND ----------

# 2. ROW FILTER: called for EVERY row of every query. TRUE = row visible.
#    Scales to thousands of clients: adding a client = adding a row, not a new group or catalog.
spark.sql(f"""
  CREATE OR REPLACE FUNCTION {C}.gov.client_filter(row_client_id STRING)
  RETURNS BOOLEAN
  COMMENT 'Row filter: caller sees only clients mapped to them in gov.client_access'
  RETURN
    is_account_group_member('bri_ops_all_clients')            -- optional ops group: all clients
    OR EXISTS (
      SELECT 1 FROM {C}.gov.client_access a
      WHERE a.principal = current_user()
        AND (a.client_id = '*' OR a.client_id = row_client_id)
    )
""")

# 3. COLUMN MASKS: return the real value only to allowed people
spark.sql(f"""
  CREATE OR REPLACE FUNCTION {C}.gov.mask_ref(val STRING)
  RETURNS STRING
  COMMENT 'Mask bank references: ****1234 unless allowed'
  RETURN CASE
    WHEN is_account_group_member('bri_pii_readers')
      OR EXISTS (SELECT 1 FROM {C}.gov.client_access a
                 WHERE a.principal = current_user() AND a.can_see_pii)
    THEN val
    ELSE concat('****', right(val, 4))
  END
""")
spark.sql(f"""
  CREATE OR REPLACE FUNCTION {C}.gov.mask_name(val STRING)
  RETURNS STRING
  COMMENT 'Mask names: first letter + *** unless allowed'
  RETURN CASE
    WHEN is_account_group_member('bri_pii_readers')
      OR EXISTS (SELECT 1 FROM {C}.gov.client_access a
                 WHERE a.principal = current_user() AND a.can_see_pii)
    THEN val
    ELSE concat(left(val, 1), '***')
  END
""")
print("functions created")

# COMMAND ----------

# 4. Attach the filter to every Gold table (all have client_id) + masks on sensitive columns
for t in GOLD_TABLES:
    spark.sql(f"ALTER TABLE {C}.gold.{t} SET ROW FILTER {C}.gov.client_filter ON (client_id)")
    print(f"row filter on gold.{t}")

spark.sql(f"ALTER TABLE {C}.gold.payment_outcomes ALTER COLUMN channel_ref SET MASK {C}.gov.mask_ref")
spark.sql(f"ALTER TABLE {C}.gold.payment_outcomes ALTER COLUMN payer_name  SET MASK {C}.gov.mask_name")
print("masks on gold.payment_outcomes: channel_ref, payer_name")

# 5. GRANTS (least privilege): consumers read Gold only.
#    'account users' = every user in the account; in production you'd grant to specific groups.
spark.sql(f"GRANT USE CATALOG ON CATALOG {C} TO `account users`")
spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.gold TO `account users`")
#    No grants on bronze / silver / gov → nobody but the owner/pipeline can read raw data
#    or change the access table.
print("grants done")

# COMMAND ----------

# MAGIC %md
# MAGIC ### ⚠️ Why the pipeline must see ALL clients
# MAGIC Row filters also apply to the identity running MERGE. If the pipeline could only see C01,
# MAGIC MERGE would think other clients' rows don't exist → it would INSERT them again (duplicates)
# MAGIC and `NOT MATCHED BY SOURCE` logic would be wrong. In production the pipeline runs as a
# MAGIC **service principal** with `client_id = '*'`; people get only their own clients.
