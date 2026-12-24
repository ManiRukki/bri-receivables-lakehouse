# Databricks notebook source
# MAGIC %md
# MAGIC # common/silver_framework — ONE incremental MERGE engine for every Silver table
# MAGIC
# MAGIC Every Silver table follows the same pattern:
# MAGIC 1. stream ONLY new rows from its Bronze table (checkpoint)
# MAGIC 2. clean them (entity-specific function)
# MAGIC 3. MERGE into one or more targets (e.g. silver table + quarantine) — "two merges per batch"
# MAGIC 4. optional post-step (e.g. link remittance lines whose payment arrived later)
# MAGIC
# MAGIC Only step 2 and the merge rules differ per table → they live in the `ENTITIES` registry below.
# MAGIC Load with `%run ../common/config` then `%run ../common/silver_framework`.

# COMMAND ----------

# ---------------------------------------------------------------------------
# Generic building blocks
# ---------------------------------------------------------------------------

def merge_into(df, target, keys, update_when=None, update_set="*", insert=True):
    """
    Generic Delta MERGE.
      target      : full table name
      keys        : list of key columns, e.g. ["client_id", "invoice_no"]
      update_when : SQL condition for WHEN MATCHED (None = never update)
      update_set  : "*" or "t.col = s.col, ..." (custom update)
      insert      : add WHEN NOT MATCHED THEN INSERT *
    """
    view = "src_" + target.replace(".", "_")
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    clauses = []
    if update_when:
        clauses.append(f"WHEN MATCHED AND ({update_when}) THEN UPDATE SET {update_set}")
    if insert:
        clauses.append("WHEN NOT MATCHED THEN INSERT *")
    sql = f"MERGE INTO {target} AS t USING {view} AS s ON {on} " + " ".join(clauses)
    df.sparkSession.sql(sql)
    return sql


def run_incremental(entity_name):
    """Stream new bronze rows for one entity and MERGE them into all its targets."""
    e = ENTITIES[entity_name]

    for ddl in e["ddl"]:                                   # create target tables once
        spark.sql(ddl.format(C=CATALOG))
    for t in e.get("cdf_on", []):                          # Change Data Feed for downstream (Gold)
        spark.sql(f"ALTER TABLE {CATALOG}.{t} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

    def process_batch(batch_df, batch_id):
        outputs = e["transform"](batch_df)                 # {target_name: dataframe}
        for out in e["targets"]:
            df = outputs[out["name"]]
            merge_into(df, f"{CATALOG}.{out['table']}", out["keys"],
                       out.get("update_when"), out.get("update_set", "*"),
                       out.get("insert", True))
        print(f"[{entity_name}] batch {batch_id}: "
              + ", ".join(f"{k}={v.count()}" for k, v in outputs.items()))

    (spark.readStream.table(f"{CATALOG}.{e['source']}")
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver/{entity_name}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

    if e.get("post"):                                      # optional clean-up step
        e["post"]()

    for out in e["targets"]:
        full = f"{CATALOG}.{out['table']}"
        print(f"{full}: {spark.table(full).count()} rows")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Entity 1: payments  (bronze.payments → silver.payments + silver.payments_quarantine)
# ---------------------------------------------------------------------------

def transform_payments(df):
    if "purpose_code" not in df.columns:
        df = df.withColumn("purpose_code", F.lit(None).cast("string"))
    c = (df.dropDuplicates(["payment_id"])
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
    good = c.filter("dq_issue IS NULL").select(
        "payment_id", "client_id", "channel", "ach_sec_code", "channel_ref",
        "payer_name", "payer_account", F.col("amount_num").alias("amount"), "currency",
        "received_ts", F.to_date("value_date").alias("value_date"), "purpose_code",
        "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))
    bad = c.filter("dq_issue IS NOT NULL").select(
        "payment_id", "client_id", "channel", "amount", "received_at", "dq_issue",
        "_source_file", F.current_timestamp().alias("_quarantined_at"))
    return {"payments": good, "quarantine": bad}

# COMMAND ----------

# ---------------------------------------------------------------------------
# Entity 2: invoices  (bronze.invoices → silver.invoices)
# ---------------------------------------------------------------------------

INVOICE_DATE_FORMATS = ["yyyy-MM-dd", "MM/dd/yyyy", "dd-MMM-yyyy", "yyyyMMdd"]

def transform_invoices(df):
    out = (df.dropDuplicates(["client_id", "invoice_no"]).select(
        "client_id", F.trim("invoice_no").alias("invoice_no"), "customer_id",
        F.trim("customer_name").alias("customer_name"), "po_number",
        parse_date_multi("invoice_date", INVOICE_DATE_FORMATS).alias("invoice_date"),
        parse_date_multi("due_date", INVOICE_DATE_FORMATS).alias("due_date"),
        "terms", "currency",
        F.expr("try_cast(amount AS DECIMAL(18,2))").alias("invoice_amount"),
        F.upper("status").alias("status"), "_source_file",
        F.current_timestamp().alias("_silver_ts"),
        F.lit(None).cast("timestamp").alias("last_changed_at"),
        F.lit(None).cast("string").alias("change_type")))
    return {"invoices": out}

# ---------------------------------------------------------------------------
# Entity 3: invoice_changes  (bronze.invoice_changes → UPDATE silver.invoices)
# ---------------------------------------------------------------------------

def transform_invoice_changes(df):
    out = (df
        .withColumn("changed_at", F.expr("try_to_timestamp(changed_at, 'yyyy-MM-dd HH:mm:ss')"))
        .withColumn("new_amount", F.expr("try_cast(new_amount AS DECIMAL(18,2))"))
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("client_id", "invoice_no").orderBy(F.desc("changed_at"))))
        .filter("rn = 1")
        .select("client_id", "invoice_no", "change_type", "new_amount", "new_status", "changed_at"))
    return {"changes": out}

# COMMAND ----------

# ---------------------------------------------------------------------------
# Remittance (ACH + EDI 820) → silver.remittance_lines
# ---------------------------------------------------------------------------

REMIT_COLS = ["remit_source", "payment_ref", "line_seq", "payment_id", "client_id",
              "ref_qualifier", "invoice_ref", "paid_amount", "invoice_amount_stated",
              "discount_amount", "adjustment_amount", "adjustment_reason",
              "payment_related_info", "_source_file", "_silver_ts"]

def _link_payments(lines_df):
    pay = (lines_df.sparkSession.table(f"{CATALOG}.silver.payments")
           .select("payment_id", "client_id", F.col("channel_ref").alias("payment_ref")))
    return lines_df.join(pay, "payment_ref", "left")


def relink_remittance():
    """Lines whose payment arrived LATER have payment_id = null → link them now.
       Needed because incremental runs never re-read old bronze rows."""
    spark.sql(f"""
      MERGE INTO {CATALOG}.silver.remittance_lines AS t
      USING (SELECT payment_id, client_id, channel_ref AS payment_ref
             FROM {CATALOG}.silver.payments) AS s
        ON t.payment_ref = s.payment_ref AND t.payment_id IS NULL
      WHEN MATCHED THEN UPDATE SET t.payment_id = s.payment_id, t.client_id = s.client_id
    """)
    n = spark.table(f"{CATALOG}.silver.remittance_lines").filter("payment_id IS NULL").count()
    print(f"remittance lines still without a payment: {n}")


def transform_remittance_ach(df):
    parsed = (df
        .withColumn("parts", F.split(F.regexp_replace("payment_related_info", r"\\$", ""), r"\*"))
        .select(
            F.lit("ACH_CCD").alias("remit_source"),
            F.col("trace_number").alias("payment_ref"),
            F.col("addenda_seq").cast("int").alias("line_seq"),
            F.expr("try_element_at(parts, 2)").alias("ref_qualifier"),
            F.trim(F.expr("try_element_at(parts, 3)")).alias("invoice_ref"),
            F.expr("try_cast(try_element_at(parts, 5) AS DECIMAL(18,2))").alias("paid_amount"),
            F.expr("try_cast(try_element_at(parts, 6) AS DECIMAL(18,2))").alias("invoice_amount_stated"),
            F.expr("try_cast(try_element_at(parts, 7) AS DECIMAL(18,2))").alias("discount_amount"),
            F.lit(None).cast("decimal(18,2)").alias("adjustment_amount"),
            F.lit(None).cast("string").alias("adjustment_reason"),
            "payment_related_info", "_source_file",
            F.current_timestamp().alias("_silver_ts")))
    return {"lines": _link_payments(parsed).select(*REMIT_COLS)}


def transform_remittance_edi820(df):
    segs = (df.select("_source_file",
                F.posexplode(F.split(F.regexp_replace("value", r"[\r\n]", ""), "~")).alias("pos", "seg"))
            .filter(F.trim("seg") != "")
            .withColumn("p", F.split("seg", r"\*"))
            .withColumn("seg_id", F.expr("try_element_at(p, 1)")))
    w_file = Window.partitionBy("_source_file").orderBy("pos")
    segs = segs.withColumn("tx_no", F.sum(F.when(F.col("seg_id") == "ST", 1).otherwise(0)).over(w_file))
    w_tx = Window.partitionBy("_source_file", "tx_no").orderBy("pos")
    segs = segs.withColumn("line_seq", F.sum(F.when(F.col("seg_id") == "RMR", 1).otherwise(0)).over(w_tx))

    trn = segs.filter("seg_id = 'TRN'").select("_source_file", "tx_no",
            F.expr("try_element_at(p, 3)").alias("payment_ref"))
    rmr = segs.filter("seg_id = 'RMR'").select("_source_file", "tx_no", "line_seq",
            F.expr("try_element_at(p, 2)").alias("ref_qualifier"),
            F.trim(F.expr("try_element_at(p, 3)")).alias("invoice_ref"),
            F.expr("try_cast(try_element_at(p, 5) AS DECIMAL(18,2))").alias("paid_amount"),
            F.expr("try_cast(try_element_at(p, 6) AS DECIMAL(18,2))").alias("invoice_amount_stated"),
            F.expr("try_cast(try_element_at(p, 7) AS DECIMAL(18,2))").alias("discount_amount"),
            F.col("seg").alias("payment_related_info"))
    adx = segs.filter("seg_id = 'ADX'").select("_source_file", "tx_no", "line_seq",
            F.expr("try_cast(try_element_at(p, 2) AS DECIMAL(18,2))").alias("adjustment_amount"),
            F.expr("try_element_at(p, 3)").alias("adjustment_reason"))

    lines = (rmr.join(trn, ["_source_file", "tx_no"])
                .join(adx, ["_source_file", "tx_no", "line_seq"], "left")
                .withColumn("remit_source", F.lit("EDI820"))
                .withColumn("line_seq", F.col("line_seq").cast("int"))
                .withColumn("_silver_ts", F.current_timestamp()))
    return {"lines": _link_payments(lines).select(*REMIT_COLS)}

# COMMAND ----------

# ---------------------------------------------------------------------------
# Table definitions (created once; {C} = catalog)
# ---------------------------------------------------------------------------

DDL_PAYMENTS = """CREATE TABLE IF NOT EXISTS {C}.silver.payments (
  payment_id STRING, client_id STRING, channel STRING, ach_sec_code STRING, channel_ref STRING,
  payer_name STRING, payer_account STRING, amount DECIMAL(18,2), currency STRING,
  received_ts TIMESTAMP, value_date DATE, purpose_code STRING,
  _source_file STRING, _ingest_ts TIMESTAMP, _silver_ts TIMESTAMP)"""

DDL_QUARANTINE = """CREATE TABLE IF NOT EXISTS {C}.silver.payments_quarantine (
  payment_id STRING, client_id STRING, channel STRING, amount STRING, received_at STRING,
  dq_issue STRING, _source_file STRING, _quarantined_at TIMESTAMP)"""

DDL_INVOICES = """CREATE TABLE IF NOT EXISTS {C}.silver.invoices (
  client_id STRING, invoice_no STRING, customer_id STRING, customer_name STRING, po_number STRING,
  invoice_date DATE, due_date DATE, terms STRING, currency STRING, invoice_amount DECIMAL(18,2),
  status STRING, _source_file STRING, _silver_ts TIMESTAMP,
  last_changed_at TIMESTAMP, change_type STRING)"""

DDL_REMITTANCE = """CREATE TABLE IF NOT EXISTS {C}.silver.remittance_lines (
  remit_source STRING, payment_ref STRING, line_seq INT, payment_id STRING, client_id STRING,
  ref_qualifier STRING, invoice_ref STRING, paid_amount DECIMAL(18,2),
  invoice_amount_stated DECIMAL(18,2), discount_amount DECIMAL(18,2),
  adjustment_amount DECIMAL(18,2), adjustment_reason STRING,
  payment_related_info STRING, _source_file STRING, _silver_ts TIMESTAMP)"""

# COMMAND ----------

# ---------------------------------------------------------------------------
# THE REGISTRY — add a new Silver table = add one entry here
# ---------------------------------------------------------------------------

REMIT_TARGET = {"name": "lines", "table": "silver.remittance_lines",
                "keys": ["remit_source", "payment_ref", "line_seq"],
                "update_when": "t.payment_id IS NULL AND s.payment_id IS NOT NULL"}

ENTITIES = {
    "payments": {
        "source": "bronze.payments",
        "ddl": [DDL_PAYMENTS, DDL_QUARANTINE],
        "cdf_on": ["silver.payments"],
        "transform": transform_payments,
        "targets": [   # two MERGEs per batch
            {"name": "payments", "table": "silver.payments", "keys": ["payment_id"],
             "update_when": "t.amount <> s.amount OR t.received_ts <> s.received_ts"},
            {"name": "quarantine", "table": "silver.payments_quarantine", "keys": ["payment_id"]},
        ],
    },
    "invoices": {
        "source": "bronze.invoices",
        "ddl": [DDL_INVOICES],
        "cdf_on": ["silver.invoices"],
        "transform": transform_invoices,
        "targets": [
            {"name": "invoices", "table": "silver.invoices", "keys": ["client_id", "invoice_no"],
             # never revert an invoice the change feed already updated
             "update_when": "t.last_changed_at IS NULL AND t.invoice_amount <> s.invoice_amount"},
        ],
    },
    "invoice_changes": {
        "source": "bronze.invoice_changes",
        "ddl": [DDL_INVOICES],
        "transform": transform_invoice_changes,
        "targets": [
            {"name": "changes", "table": "silver.invoices", "keys": ["client_id", "invoice_no"],
             "update_when": "t.last_changed_at IS NULL OR s.changed_at > t.last_changed_at",
             "update_set": ("t.invoice_amount = COALESCE(s.new_amount, t.invoice_amount), "
                            "t.status = s.new_status, t.change_type = s.change_type, "
                            "t.last_changed_at = s.changed_at, t._silver_ts = current_timestamp()"),
             "insert": False},   # a change for an unknown invoice must not create one
        ],
    },
    "remittance_ach": {
        "source": "bronze.ach_addenda",
        "ddl": [DDL_REMITTANCE],
        "cdf_on": ["silver.remittance_lines"],
        "transform": transform_remittance_ach,
        "targets": [REMIT_TARGET],
        "post": relink_remittance,
    },
    "remittance_edi820": {
        "source": "bronze.edi820",
        "ddl": [DDL_REMITTANCE],
        "cdf_on": ["silver.remittance_lines"],
        "transform": transform_remittance_edi820,
        "targets": [REMIT_TARGET],
        "post": relink_remittance,
    },
}

print("silver entities:", ", ".join(ENTITIES))
