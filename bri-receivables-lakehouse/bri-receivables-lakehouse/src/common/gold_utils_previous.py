# Databricks notebook source
# MAGIC %md
# MAGIC # common/gold_utils — shared helpers for Gold notebooks
# MAGIC Load after config: `%run ../common/config` then `%run ../common/gold_utils`

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")

def merge_gold(df, table, keys, compare_cols):
    """
    Save a recomputed Gold result WITHOUT overwriting the table:
      - insert new rows
      - update rows whose compare_cols changed
      - delete rows that no longer exist in the new result
    `<=>` is null-safe equality (null <=> null is true).
    """
    full = f"{CATALOG}.gold.{table}"
    if not spark.catalog.tableExists(full):
        df.limit(0).write.saveAsTable(full)                 # create empty table with the right schema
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
