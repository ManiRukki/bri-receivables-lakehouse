# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# STEP 1: Fake customer change feed (all data is made up)
#
# Imagine a customer table in a source database. Every time a row changes,
# the database sends out one "change event". This script creates those events.
#
#   op = "I"  insert: a new customer
#   op = "U"  update: an existing customer changed
#   op = "D"  delete: the customer was removed
#
#   seq = the order in which changes REALLY happened in the source.
#         Files can arrive in the wrong order, so always trust seq.

import json
import os
import random
from datetime import datetime, timedelta

# Use the same CATALOG and SCHEMA in all three files.
# "workspace" is the usual default catalog on Databricks Free Edition.
CATALOG = "bri_dev"
SCHEMA = "receivables_practice"

if "spark" in globals():  # running on Databricks
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
    OUT_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/landing/customer_feed"
else:                     # running on a laptop
    OUT_DIR = "customer_feed"

NUM_CUSTOMERS = 50
NUM_CHANGES = 150      # updates and deletes after the first inserts
NUM_BATCHES = 5        # number of files that "arrive"
DUPLICATE_RATE = 0.05  # 5% of events are sent twice
LATE_RATE = 0.05       # 5% of events arrive one file late

random.seed(42)        # same data every run, so results are easy to compare

CITIES = ["Chicago", "Tampa", "Newark", "Dallas", "Denver"]
START = datetime(2027, 1, 1, 9, 0, 0)

# COMMAND ----------

# Part A: make the changes in their true order

source_table = {}  # what the source database looks like right now
events = []


def add_event(op, row):
    seq = len(events) + 1
    events.append({
        "event_id": f"evt-{seq:05d}",
        "seq": seq,
        "op": op,
        "event_ts": (START + timedelta(minutes=seq)).isoformat(),
        **row,
    })


for n in range(1, NUM_CUSTOMERS + 1):
    row = {
        "customer_id": f"C{n:04d}",
        "customer_name": f"Test Company {n}",
        "city": random.choice(CITIES),
        "status": "ACTIVE",
    }
    source_table[row["customer_id"]] = row
    add_event("I", row)

for _ in range(NUM_CHANGES):
    customer_id = random.choice(sorted(source_table))
    if random.random() < 0.10:
        add_event("D", source_table.pop(customer_id))
    else:
        row = dict(source_table[customer_id])
        if random.random() < 0.5:
            row["city"] = random.choice([c for c in CITIES if c != row["city"]])
        else:
            row["status"] = "ON_HOLD" if row["status"] == "ACTIVE" else "ACTIVE"
        source_table[customer_id] = row
        add_event("U", row)

# COMMAND ----------

# Part B: split into files, then make delivery messy like real life

batches = [[] for _ in range(NUM_BATCHES)]
batch_size = -(-len(events) // NUM_BATCHES)  # divide and round up
late_count = 0
duplicate_count = 0

for i, event in enumerate(events):
    b = i // batch_size
    if b < NUM_BATCHES - 1 and random.random() < LATE_RATE:
        b += 1
        late_count += 1
    batches[b].append(event)
    if random.random() < DUPLICATE_RATE:
        batches[min(b + random.randint(0, 1), NUM_BATCHES - 1)].append(event)
        duplicate_count += 1

for batch in batches:
    random.shuffle(batch)

# COMMAND ----------

# Part C: write the files

feed_dir = os.path.join(OUT_DIR, "events")
answer_dir = os.path.join(OUT_DIR, "answer_key")
os.makedirs(feed_dir, exist_ok=True)
os.makedirs(answer_dir, exist_ok=True)


def write_json_lines(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


for n, batch in enumerate(batches, start=1):
    write_json_lines(os.path.join(feed_dir, f"batch_{n:02d}.json"), batch)

# The answer key is the true final table. Silver must match it exactly.
write_json_lines(
    os.path.join(answer_dir, "expected_customers.json"),
    [source_table[k] for k in sorted(source_table)],
)

ops = [e["op"] for e in events]
print("Real changes      :", len(events))
print("  inserts         :", ops.count("I"))
print("  updates         :", ops.count("U"))
print("  deletes         :", ops.count("D"))
print("Late events       :", late_count)
print("Duplicate events  :", duplicate_count)
print("Lines in all files:", sum(len(b) for b in batches))
print("Customers left    :", len(source_table), "<- Silver should end with this many")
