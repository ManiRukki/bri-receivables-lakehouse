# BRI-style Receivables Lakehouse (practice project)

A practice version of a bank's payments/receivables lakehouse on Databricks:
raw payments, invoices and remittance files → **Bronze → Silver → Gold**,
incremental, idempotent (MERGE), multi-tenant (`client_id` everywhere).

## Layout

```
bri-receivables-lakehouse/
├── databricks.yml                  # the pipeline as a Job (Asset Bundle) — used for CI/CD later
├── src/
│   ├── 00_setup.py                 # catalog, schemas, volumes (run once)
│   ├── common/config.py            # shared settings + helpers (every notebook %runs this)
│   ├── bronze/                     # raw → Delta, Auto Loader, incremental
│   │   ├── payments.py
│   │   ├── invoices.py
│   │   ├── invoice_changes.py
│   │   ├── ach_addenda.py
│   │   └── edi820.py
│   ├── silver/                     # clean, dedupe, quarantine, MERGE
│   │   ├── payments.py
│   │   ├── invoices.py
│   │   ├── invoice_changes.py      # run after silver/invoices
│   │   ├── remittance_ach.py       # run after silver/payments
│   │   └── remittance_edi820.py    # run after silver/payments
│   └── checks/validate_counts.py   # expected vs actual counts
└── README.md
```

## Tables

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `bronze.payments` | payment events, as received (JSON) |
| Bronze | `bronze.invoices` | open invoices per client (CSV) |
| Bronze | `bronze.invoice_changes` | corrections / cancellations (CSV) |
| Bronze | `bronze.ach_addenda` | ACH CCD+ remittance lines (CSV) |
| Bronze | `bronze.edi820` | EDI 820 files, one row per file (text) |
| Silver | `silver.payments` | 1 clean row per payment |
| Silver | `silver.payments_quarantine` | bad rows + reason |
| Silver | `silver.invoices` | current state of every invoice |
| Silver | `silver.remittance_lines` | every "this payment is for invoice X" line, all formats |

## Run order (manual)

1. `00_setup` → upload data to the `landing.raw` volume
2. all `bronze/*`
3. `silver/payments`, `silver/invoices`
4. `silver/invoice_changes`, `silver/remittance_ach`, `silver/remittance_edi820`
5. `checks/validate_counts` → everything should be ✅

Every notebook is **safe to re-run** (Auto Loader checkpoints + MERGE).

## Parameters (widgets in `common/config`)

| widget | default | change it when |
|---|---|---|
| `catalog` | `bri_dev` | a different environment (`bri_test`, `bri_prod`) |
| `landing_root` | `/Volumes/<catalog>/landing/raw` | data lives in S3: `s3://<bucket>/landing` |
| `checkpoint_root` | `/Volumes/<catalog>/ops/checkpoints` | rarely |

## Git workflow

```
main ← protected, what "prod" runs
  └── feature/<what-you-change>   ← you work here, then open a Pull Request
```
1. Databricks Git folder → branch dropdown → **create branch** `feature/xyz`
2. edit + run notebooks
3. **Commit & push** from the Git folder dialog
4. GitHub → open a **Pull Request** → review → merge into `main`

## Roadmap

- [x] Bronze: payments, invoices, invoice changes, ACH addenda, EDI 820
- [x] Silver: payments (+ quarantine), invoices (+ changes), remittance (ACH, EDI 820)
- [ ] Remittance: ISO 20022 (XML), lockbox OCR, email
- [ ] Gold: cash application (match payments ↔ invoices), exceptions, daily summary, reconciliation
- [ ] Security: row filter by `client_id`, column masks, grants
- [ ] S3 landing via external location
- [ ] CI/CD: GitHub Actions → `databricks bundle deploy`
