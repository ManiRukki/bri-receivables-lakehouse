# Databricks notebook source
# MAGIC %md
# MAGIC # common/config
# MAGIC Shared settings + helper functions. Every other notebook loads this first with:
# MAGIC ```
# MAGIC %run ../common/config
# MAGIC ```
# MAGIC **Why one config file:** paths and names live in ONE place. Moving from a Volume to S3
# MAGIC (or from dev to prod) means changing a parameter, not editing 10 notebooks.

# COMMAND ----------

from pyspark.sql import functions as F, Window

# Parameters (widgets). A Job can pass different values; defaults are for dev.
dbutils.widgets.text("catalog", "bri_dev")
dbutils.widgets.text("landing_root", "s3://bri-payments-project/receivables_lakehouse_data/receivables_data/landing")      # empty = use the Volume below
dbutils.widgets.text("checkpoint_root", "")   # empty = use the Volume below

CATALOG = dbutils.widgets.get("catalog")

# Where raw files land.
#   Volume (works everywhere):  /Volumes/bri_dev/landing/raw
#   S3 later (needs an external location):  s3://your-bucket/landing
LANDING = dbutils.widgets.get("landing_root") or f"/Volumes/{CATALOG}/landing/raw"

# Where Auto Loader keeps its memory (schemas + checkpoints). Never delete this folder.
CHECKPOINTS = dbutils.widgets.get("checkpoint_root") or f"/Volumes/{CATALOG}/ops/checkpoints"

print(f"catalog     : {CATALOG}")
print(f"landing     : {LANDING}")
print(f"checkpoints : {CHECKPOINTS}")

# COMMAND ----------

def ingest_to_bronze(table, source_subpath, file_format, reader_options=None):
    """
    Generic Bronze loader (Auto Loader). Used by every bronze/*.py notebook.
      table          : bronze table name, e.g. "payments"
      source_subpath : folder under LANDING, e.g. "payments" or "remittance/edi820"
      file_format    : "json", "csv" or "text"
      reader_options : extra options, e.g. {"header": "true"}
    - Incremental: the checkpoint remembers which files were already loaded.
    - Schema drift: a NEW column stops the first run on purpose; we retry once and
      mergeSchema lets the Delta table add the column.
    """
    full_table = f"{CATALOG}.bronze.{table}"

    def run_once():
        reader = (spark.readStream
                  .format("cloudFiles")                                   # Auto Loader
                  .option("cloudFiles.format", file_format)
                  .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/schemas/{table}"))
        for key, value in (reader_options or {}).items():
            reader = reader.option(key, value)

        df = (reader.load(f"{LANDING}/{source_subpath}")
              .withColumn("_source_file", F.col("_metadata.file_path"))  # audit: which file
              .withColumn("_ingest_ts", F.current_timestamp()))          # audit: when loaded

        (df.writeStream
           .option("checkpointLocation", f"{CHECKPOINTS}/bronze/{table}")
           .option("mergeSchema", "true")                                # allow new columns
           .trigger(availableNow=True)                                   # load new files, then stop
           .toTable(full_table)
           .awaitTermination())

    for attempt in (1, 2):
        try:
            run_once()
            break
        except Exception as e:
            if attempt == 1 and "UNKNOWN_FIELD" in str(e):
                print("New column detected (schema drift) -> schema saved, retrying once...")
                continue
            raise

    print(f"{full_table}: {spark.table(full_table).count()} rows")


def parse_date_multi(col_name, formats):
    """Try several date formats; keep the first that works (coalesce). Bad values -> null."""
    return F.coalesce(*[
        F.to_date(F.expr(f"try_to_timestamp({col_name}, '{fmt}')")) for fmt in formats
    ])


def create_remittance_table():
    """One table for ALL remittance formats (ACH, EDI 820, later ISO 20022, lockbox, email)."""
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {CATALOG}.silver.remittance_lines (
        remit_source           STRING,          -- ACH_CCD, EDI820, ...
        payment_ref            STRING,          -- trace number / end-to-end id
        line_seq               INT,             -- line number inside one payment
        payment_id             STRING,          -- link to silver.payments (null until linked)
        client_id              STRING,          -- tenant
        ref_qualifier          STRING,          -- IV = invoice
        invoice_ref            STRING,          -- invoice number as the customer wrote it
        paid_amount            DECIMAL(18,2),
        invoice_amount_stated  DECIMAL(18,2),
        discount_amount        DECIMAL(18,2),
        adjustment_amount      DECIMAL(18,2),
        adjustment_reason      STRING,
        payment_related_info   STRING,          -- raw text, kept for audit
        _source_file           STRING,
        _silver_ts             TIMESTAMP
      )
    """)


def merge_remittance(new_df):
    """Insert new remittance lines; link a line to its payment if the payment arrived later."""
    new_df.createOrReplaceTempView("new_remit")
    spark.sql(f"""
      MERGE INTO {CATALOG}.silver.remittance_lines AS t
      USING new_remit AS s
        ON  t.remit_source = s.remit_source
        AND t.payment_ref  = s.payment_ref
        AND t.line_seq     = s.line_seq
      WHEN MATCHED AND t.payment_id IS NULL AND s.payment_id IS NOT NULL
        THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
    """)
