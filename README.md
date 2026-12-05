# favorita-etl-pipeline

An end-to-end ETL pipeline for the Corporación Favorita grocery sales
subset (8 stores × 30 items, 2016-01-01–2017-08-15). Python standard
library + SQLite only — no Airflow, no dbt, nothing to install.

It is the data-engineering companion to the
[smart-retail-demand-analytics](https://github.com/Isaac1z12/smart-retail-demand-analytics)
project: that repo analyses and models the same data; this repo gets
the data into a warehouse reliably, every day, with proof that it is
correct. The mart this pipeline builds is the same 124,007-row fact
table the retail project models (test MAE 17.00, R² 0.69 there).

## What it proves (resume lines)

- End-to-end ETL pipeline: extract → transform → load → checks → schedule
- Data quality checks on every run (row counts, NULLs, ranges,
  uniqueness, reconciliation against locked counts)
- Incremental loading with a watermark: only new data is processed
- Idempotent loads: re-running the same input changes nothing
- Late-data handling: rows on or before the watermark are refused,
  with a clear instruction to rebuild

## Architecture

```
data/raw/                     raw CSVs (the pipeline's only inputs)
  subset_favorita_raw.csv     113,906 sales rows (8 stores x 30 items)
  stores.csv  items.csv  oil.csv  holidays_events.csv  transactions.csv
  incremental/                drop folder for new sales files (sales_*.csv)
    archive/                  processed drops, moved here after each run
        |
        v
src/extract.py                read + type + validate against the locked subset
        |
        v
src/transform.py              clean (pure functions, unit-tested)
  - round fractional unit sales (halves up); truncate negatives to 0
  - forward-fill the oil price (186 days in the window)
  - map holidays to National / Regional / Local / None
  - densify: zero-fill only on days the store was open (10,101 rows)
        |
        v
src/load.py                   SQLite warehouse (data/warehouse/*.sqlite)
  staging  stg_sales, stg_stores, stg_items, stg_oil,
           stg_holidays_events, stg_transactions   (source as it arrived)
  mart     dim_store (8), dim_product (30), fact_daily_sales (124,007)
  history  pipeline_runs (one row per run: mode, counts, checks, timing)
        |
        v
src/checks.py                 quality gates; a failed check rolls the run back
        |
        v
run_daily.sh / cron           02:00 daily incremental run (no-op if no new data)
```

## How to run

```bash
# Full rebuild from the locked subset (also the first run ever)
python3 src/run_pipeline.py --full

# Incremental: only rows newer than the watermark (the default)
python3 src/run_pipeline.py

# Unit tests (standard library only, no database needed except the
# end-to-end fixture, which builds its own temp warehouse)
python3 -m unittest discover -s tests -v

# Daily schedule (cron, 02:00)
0 2 * * * /path/to/favorita-etl-pipeline/run_daily.sh
```

New data arrives by dropping a file into `data/raw/incremental/`
named `sales_*.csv` with the same columns as the subset file
(`date,store_nbr,item_nbr,unit_sales,onpromotion`). The next run
loads it, densifies it, and archives the file. Rows dated on or
before the watermark are late data: the run refuses them and tells
you to rebuild with `--full`.

Exit codes: 0 = success, 1 = a check failed (warehouse unchanged),
2 = bad input or late data.

## Stage by stage

| Stage | Input | Output |
|---|---|---|
| extract | 6 CSVs in `data/raw/` (+ drops) | typed records; a report of rows read, duplicates, out-of-scope rows |
| transform | extracted records | fact rows (densified) + stats (zero-fill, fractional, truncated, oil-filled days) |
| load | fact rows + reference data | staging tables, mart tables, one `pipeline_runs` row |
| checks | warehouse + locked counts | pass/fail per check; commit only if all pass |
| schedule | watermark in `pipeline_runs` | next run processes only newer dates; cron via `run_daily.sh` |

## Locked counts (a wrong input fails loudly)

Every full run verifies these; they were locked in week 4 of the
retail project and re-verified independently in week 5:

| Count | Value |
|---|---|
| subset sales rows | 113,906 (train 104,477 / test 9,429) |
| (store, item) pairs present | 225 of 240 |
| zero-fill rows (store-open days only) | 10,101 |
| densified fact rows | 124,007 |
| fractional unit-sales rows rounded | 14,537 (13 round to 0) |
| negative sales rows truncated | 3 |
| oil price days forward-filled | 186 |
| holiday rows in window, all types | 116 rows / 101 dates |
| holiday rows kept (Holiday/Event/Additional/Bridge) | 108 rows / 95 dates |
| foot-traffic rows filled with store median | 342 |

## Data

Source: Corporación Favorita Grocery Sales Forecasting (Kaggle
competition, mirrored at
`ruiyuanfan/corporacin-favorita-grocery-sales-forecasting`). The
subset is 8 stores spanning types A–E and 5 cities, and the top 5
sellers in each of 6 families (GROCERY I, BEVERAGES, CLEANING,
PRODUCE, DAIRY, BREAD/BAKERY). `data/raw/` holds only the subset and
the five small reference files (~5.4 MB total); the 863 MB full
`train.csv` is deliberately not included.

## Limitations (honest)

- **No modelling.** The pipeline stops at the fact table. Demand
  forecasting (and its MAE 17.00 / R² 0.69) lives in the retail
  project; those numbers are verification references here, not
  something this pipeline recomputes.
- **Incremental means new dates only.** A file with dates on or
  before the watermark is late data and needs a `--full` rebuild.
  This is a deliberate contract, not a missing feature.
- **Zero sales are inferred, not observed.** A missing store × item
  × day is treated as 0, but only on days the store was open (per
  `transactions.csv`). A closed day has no row at all — including
  store 18's 110-day closure (2016-08-15–12-02).
- **Oil price is one national series**, forward-filled over weekends
  and holidays; it is a weak proxy for local cost pressure.
- **Holiday mapping is rule-based** (National > Regional > Local);
  a mislabelled locale would mislabel the event.
- **A subset, not the full dataset**: 8 of 54 stores, 30 of 4,100
  items, top sellers only.
