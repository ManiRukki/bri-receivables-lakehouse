# Databricks notebook source
# MAGIC %md
# MAGIC # common/gold_utils — shared helpers for Gold notebooks
# MAGIC Load after config: `%run ../common/config` then `%run ../common/gold_utils`

# COMMAND ----------

def merge_gold(df, table, keys, compare_cols=None):
    """
    Save a recomputed Gold result WITHOUT overwriting the table:
      - insert new rows
      - update rows where ANY column changed (compare_cols=None → all non-key columns)
      - delete rows that no longer exist in the new result
    """
    full = f"{CATALOG}.gold.{table}"
    if not spark.catalog.tableExists(full):
        df.limit(0).write.saveAsTable(full)
    # schema evolution: add new columns to the table first
    existing = set(spark.table(full).columns)
    missing = [f for f in df.schema.fields if f.name not in existing]
    if missing:
        cols = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in missing)
        spark.sql(f"ALTER TABLE {full} ADD COLUMNS ({cols})")
        print(f"{full}: added columns {[f.name for f in missing]}")
    # compare ALL columns except keys and audit timestamps → no column can be forgotten
    if compare_cols is None:
        compare_cols = [c for c in df.columns if c not in keys and not c.startswith("_")]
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
