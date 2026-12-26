# STEP 2: Bronze and Silver
#
# This is PIPELINE code. Do not run it cell by cell like a notebook.
# Add it to an ETL pipeline as a source file, then run the pipeline.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "bri_dev"
SCHEMA = "receivables_practice"
EVENTS_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/landing/customer_feed/events"

BRONZE = f"{CATALOG}.{SCHEMA}.bronze_customer_events"
SILVER = f"{CATALOG}.{SCHEMA}.silver_customers"


# ---------- BRONZE: keep every event exactly as it arrived ----------
# Auto Loader ("cloudFiles") remembers which files it already read,
# so each run picks up only new files.
@dp.table(name=BRONZE, comment="Raw customer change events, duplicates included")
def bronze_customer_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        # seq must be a number. As text, "100" sorts before "99".
        .option("cloudFiles.schemaHints", "seq BIGINT, event_ts TIMESTAMP")
        .load(EVENTS_PATH)
        # These two columns let us trace any record back to its file.
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )


# ---------- CHECK: drop events that Silver could not use ----------
@dp.view(name="customer_events_valid")
@dp.expect_or_drop("has_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("has_seq", "seq IS NOT NULL")
@dp.expect_or_drop("known_op", "op IN ('I', 'U', 'D')")
def customer_events_valid():
    return spark.readStream.table(BRONZE)


# ---------- SILVER: one row per customer, latest version only ----------
dp.create_streaming_table(name=SILVER, comment="Current customers (SCD Type 1)")

dp.create_auto_cdc_flow(
    target=SILVER,
    source="customer_events_valid",
    keys=["customer_id"],                    # which row does this event belong to?
    sequence_by=F.col("seq"),                # which event is newest?
    apply_as_deletes=F.expr("op = 'D'"),     # which events remove the row?
    except_column_list=["event_id", "op", "source_file", "ingested_at", "_rescued_data"],
    stored_as_scd_type=1,                    # keep only the latest, no history
)
