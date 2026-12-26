# Databricks notebook source
# MAGIC %md
# MAGIC # checks/validate_counts — did every layer load what we expect?
# MAGIC Run after the pipeline. Any ❌ = something to investigate.
# MAGIC (Expected numbers are for the original dataset. If you upload the extra
# MAGIC test payment files: bronze.payments +6, silver.payments +5.)

# COMMAND ----------

# MAGIC %run ../common/config

# COMMAND ----------

C = CATALOG
checks = [
    ("bronze.payments",                    f"SELECT COUNT(*) FROM {C}.bronze.payments",                1035),
    ("bronze.invoices",                    f"SELECT COUNT(*) FROM {C}.bronze.invoices",                1330),
    ("bronze.invoice_changes",             f"SELECT COUNT(*) FROM {C}.bronze.invoice_changes",         45),
    ("bronze.ach_addenda",                 f"SELECT COUNT(*) FROM {C}.bronze.ach_addenda",             167),
    ("bronze.edi820 (files)",              f"SELECT COUNT(*) FROM {C}.bronze.edi820",                  183),
    ("silver.payments",                    f"SELECT COUNT(*) FROM {C}.silver.payments",                1003),
    ("silver.payments_quarantine",         f"SELECT COUNT(*) FROM {C}.silver.payments_quarantine",     10),
    ("silver.payments duplicates",         f"SELECT COUNT(*) - COUNT(DISTINCT payment_id) FROM {C}.silver.payments", 0),
    ("silver.invoices",                    f"SELECT COUNT(*) FROM {C}.silver.invoices",                1330),
    ("silver.invoices bad dates",          f"SELECT COUNT(*) FROM {C}.silver.invoices WHERE invoice_date IS NULL OR due_date IS NULL", 0),
    ("silver.invoices CANCELLED",          f"SELECT COUNT(*) FROM {C}.silver.invoices WHERE status = 'CANCELLED'", 15),
    ("silver.invoices corrected",          f"SELECT COUNT(*) FROM {C}.silver.invoices WHERE change_type = 'AMOUNT_CORRECTION'", 30),
    ("remittance ACH lines",               f"SELECT COUNT(*) FROM {C}.silver.remittance_lines WHERE remit_source = 'ACH_CCD'", 167),
    ("remittance ACH linked",              f"SELECT COUNT(*) FROM {C}.silver.remittance_lines WHERE remit_source = 'ACH_CCD' AND payment_id IS NOT NULL", 164),
    ("remittance EDI lines",               f"SELECT COUNT(*) FROM {C}.silver.remittance_lines WHERE remit_source = 'EDI820'", 286),
    ("remittance EDI linked",              f"SELECT COUNT(*) FROM {C}.silver.remittance_lines WHERE remit_source = 'EDI820' AND payment_id IS NOT NULL", 285),
    ("remittance EDI adjustments",         f"SELECT COUNT(*) FROM {C}.silver.remittance_lines WHERE remit_source = 'EDI820' AND adjustment_amount IS NOT NULL", 14),
        # ---------- gold ----------
    ("gold.payment_outcomes",              f"SELECT COUNT(*) FROM {C}.gold.payment_outcomes",                      1003),
    ("gold.cash_applications",             f"SELECT COUNT(*) FROM {C}.gold.cash_applications",                     449),
    ("gold MATCHED",                       f"SELECT COUNT(*) FROM {C}.gold.payment_outcomes WHERE result = 'MATCHED'", 348),
    ("gold exceptions",                    f"SELECT COUNT(*) FROM {C}.gold.payment_outcomes WHERE result LIKE 'EXCEPTION%'", 53),
    ("gold.invoice_status",                f"SELECT COUNT(*) FROM {C}.gold.invoice_status",                        1330),
    ("gold SHORT_PAID invoices",           f"SELECT COUNT(*) FROM {C}.gold.invoice_status WHERE invoice_status = 'SHORT_PAID'", 32),
    ("gold money balance (must be 0)",     f"SELECT COUNT(*) FROM {C}.gold.payment_outcomes WHERE amount <> applied_total + unapplied_total", 0),
    # ---------- security ----------
    ("row filters on gold tables",   f"SELECT COUNT(*) FROM {C}.information_schema.row_filters WHERE table_schema = 'gold'", 4),
    ("column masks on gold",         f"SELECT COUNT(*) FROM {C}.information_schema.column_masks WHERE table_schema = 'gold'", 2),
]

rows = []
for name, query, expected in checks:
    try:
        actual = spark.sql(query).collect()[0][0]
    except Exception as e:
        actual = "missing"
    rows.append((name, str(expected), str(actual), "✅" if actual == expected else "❌"))

display(spark.createDataFrame(rows, ["check", "expected", "actual", "ok"]))
