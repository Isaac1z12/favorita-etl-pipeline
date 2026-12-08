# favorita-etl-pipeline

An end-to-end ETL pipeline for two real grocery sales sources.
Python standard library + SQLite only — no Airflow, no dbt, nothing
to install.

1. **Favorita** (Ecuador, 8 stores × 30 items, 2016-01-01–2017-08-15):
   the original source. The mart this branch builds is the same
   124,007-row fact table the retail project models (test MAE 17.00,
   R² 0.69 there).
2. **Rossmann** (Germany, 1,115 drugstores, 2013-01-01–2015-07-31):
   the second source, added 2026-12-08 to prove the pipeline
   generalises instead of being tailor-made for one file. Its mart
   is a separate 844,392-row fact table (store × day) -- the two
   sources are never merged, because their granularities and units
   differ (Rossmann sales are revenue in euros; Favorita sales are
   item counts).

It is the data-engineering companion to the
[smart-retail-demand-analytics](https://github.com/Isaac1z12/smart-retail-demand-analytics)
project: that repo analyses and models the Favorita data; this repo
gets data into a warehouse reliably, every day, with proof that it
is correct.

## What it proves (resume lines)

- End-to-end ETL pipeline: extract → transform → load → checks → schedule
- Two real sources through one shared skeleton (Favorita + Rossmann),
  kept in separate fact tables because their granularities and units differ
- Data quality checks on every run (row counts, NULLs, ranges,
  uniqueness, reconciliation against locked counts)
- Incremental loading with a watermark: only new data is processed
- Idempotent loads: re-running the same input changes nothing
- Late-data handling: rows on or before the watermark are refused,
  with a clear instruction to rebuild

## Architecture

```
data/raw/                     Favorita raw CSVs (the pipeline's only inputs)
  subset_favorita_raw.csv     113,906 sales rows (8 stores x 30 items)
  stores.csv  items.csv  oil.csv  holidays_events.csv  transactions.csv
  incremental/                drop folder for new sales files (sales_*.csv)
    archive/                  processed drops, moved here after each run
data/raw/rossmann/            Rossmann raw CSVs (second source)
  train.csv                   1,017,209 sales rows (1,115 stores x day)
  store.csv                   1,115 store profiles
  incremental/                drop folder (rossmann_sales_*.csv)
    archive/
        |
        v
src/extract.py                Favorita: read + type + validate (locked subset)
src/extract_rossmann.py       Rossmann: read + type + validate (locked source)
        |
        v
src/transform.py              Favorita clean (pure functions, unit-tested)
  - round fractional unit sales (halves up); truncate negatives to 0
  - forward-fill the oil price (186 days in the window)
  - map holidays to National / Regional / Local / None
  - densify: zero-fill only on days the store was open (10,101 rows)
src/transform_rossmann.py     Rossmann clean (pure functions, unit-tested)
  - drop closed days (Open=0, 172,817 rows); no densification --
    a missing (store, date) pair gets no row at all (33,120)
  - map StateHoliday codes to Public / Easter / Christmas / None
        |
        v
src/load.py / load_rossmann.py  SQLite warehouse (data/warehouse/*.sqlite)
  staging  stg_sales, stg_stores, stg_items, stg_oil,
           stg_holidays_events, stg_transactions   (source as it arrived)
           stg_rossmann_sales, stg_rossmann_stores
  mart     dim_store (8), dim_product (30), fact_daily_sales (124,007)
           dim_rossmann_store (1,115),
           fact_rossmann_daily_sales (844,392)
  history  pipeline_runs (one row per run: source, mode, counts,
           checks, timing)
        |
        v
src/checks.py                 quality gates; a failed check rolls the run back
        |
        v
run_daily.sh / cron           02:00 daily incremental run, both sources
                              (no-op if no new data)
```

The two sources share one warehouse file, one checks framework, one
run history and one schedule -- but never one fact table. A Favorita
full rebuild replaces only the Favorita tables (in a temp database,
then atomically swapped); a Rossmann full rebuild clears and rebuilds
only the Rossmann tables, in place inside one transaction, because
replacing the shared file would wipe the Favorita tables.

## How to run

```bash
# Favorita: full rebuild from the locked subset (also the first run ever)
python3 src/run_pipeline.py --full

# Favorita incremental: only rows newer than the watermark (the default)
python3 src/run_pipeline.py

# Rossmann: same contract, separate runner and watermark
python3 src/run_rossmann.py --full
python3 src/run_rossmann.py

# Unit tests (standard library only, no database needed except the
# end-to-end fixtures, which build their own temp warehouses)
python3 -m unittest discover -s tests -v

# Daily schedule (cron, 02:00) -- runs both sources, one after the
# other; a failure in one never skips the other
0 2 * * * /path/to/favorita-etl-pipeline/run_daily.sh
```

New Favorita data arrives by dropping a file into
`data/raw/incremental/` named `sales_*.csv` with the same columns as
the subset file (`date,store_nbr,item_nbr,unit_sales,onpromotion`).
New Rossmann data arrives by dropping a file into
`data/raw/rossmann/incremental/` named `rossmann_sales_*.csv` with
the same columns as train.csv
(`Store,DayOfWeek,Date,Sales,Customers,Open,Promo,StateHoliday,SchoolHoliday`).
The next run loads it and archives the file. Rows dated on or before
the watermark are late data: the run refuses them and tells you to
rebuild with `--full`.

Exit codes: 0 = success, 1 = a check failed (warehouse unchanged),
2 = bad input or late data.

## Stage by stage

| Stage | Input | Output |
|---|---|---|
| extract | 6 Favorita CSVs in `data/raw/` (+ drops); 2 Rossmann CSVs in `data/raw/rossmann/` (+ drops) | typed records; a report of rows read, duplicates, out-of-scope rows |
| transform | extracted records | fact rows + stats (Favorita: densified; Rossmann: closed days dropped, no densification) |
| load | fact rows + reference data | staging tables, mart tables, one `pipeline_runs` row (with `source`) |
| checks | warehouse + locked counts | pass/fail per check; commit only if all pass |
| schedule | watermark in `pipeline_runs` (per source) | next run processes only newer dates; cron via `run_daily.sh` |

## Locked counts (a wrong input fails loudly)

Every full run verifies these; the Favorita counts were locked in
week 4 of the retail project and re-verified independently in week 5.
The Rossmann counts were measured from the downloaded mirror files on
2026-12-08 and re-verified with an independent second scan that
reconciles open + closed rows against the all-rows totals.

### Favorita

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

### Rossmann

Two levels are locked, because the pipeline drops closed days before
building the mart: "in source file" counts over all 1,017,209 rows
prove the file is the expected file; "on open days" counts prove the
fact table holds exactly the open days. Most public holidays fall on
closed days, so the two levels differ sharply (20,260 'a' rows in the
file, only 694 on open days).

| Count | Value |
|---|---|
| train rows | 1,017,209 |
| stores | 1,115 |
| open rows (fact rows) | 844,392 |
| closed rows dropped | 172,817 |
| missing (store, date) pairs with no row | 33,120 |
| promo rows in source file / on open days | 388,080 / 376,896 |
| state holiday 'a' (public) in file / on open days | 20,260 / 694 |
| state holiday 'b' (Easter) in file / on open days | 6,690 / 145 |
| state holiday 'c' (Christmas) in file / on open days | 4,100 / 71 |
| school holiday rows in file / on open days | 181,721 / 163,457 |
| negative sales rows truncated | 0 |
| open days with zero sales | 54 |
| open days with zero customers | 52 |
| stores with missing CompetitionDistance | 3 |

## Data

### Favorita

Source: Corporación Favorita Grocery Sales Forecasting (Kaggle
competition, mirrored at
`ruiyuanfan/corporacin-favorita-grocery-sales-forecasting`). The
subset is 8 stores spanning types A–E and 5 cities, and the top 5
sellers in each of 6 families (GROCERY I, BEVERAGES, CLEANING,
PRODUCE, DAIRY, BREAD/BAKERY). `data/raw/` holds only the subset and
the five small reference files (~5.4 MB total); the 863 MB full
`train.csv` is deliberately not included.

### Rossmann

Source: Rossmann Store Sales (Kaggle competition, 2015, German
drugstore chain), mirrored at
`chakramlops/rossmann-store-sales-dataset` (Apache 2.0, no
competition-rules acceptance needed). Fetch it with:

```bash
kaggle datasets download chakramlops/rossmann-store-sales-dataset -p data/raw/rossmann --unzip
```

`data/raw/rossmann/` then holds train.csv (1,017,209 rows,
2013-01-01–2015-07-31) and store.csv (1,115 stores). The 38 MB
train.csv is deliberately not committed to the repo (same rule as
Favorita's 863 MB file, which also lives outside the repo). The test.csv holdout (41,088 rows,
2015-08-01–09-17) is deliberately not loaded: it has no Sales or
Customers values, so there is nothing to load from it.

## Limitations (honest)

- **No modelling.** The pipeline stops at the fact tables. Demand
  forecasting (and its MAE 17.00 / R² 0.69) lives in the retail
  project; those numbers are verification references here, not
  something this pipeline recomputes.
- **Incremental means new dates only.** A file with dates on or
  before the watermark is late data and needs a `--full` rebuild.
  This is a deliberate contract, not a missing feature.
- **Zero sales are inferred, not observed (Favorita).** A missing
  store × item × day is treated as 0, but only on days the store was
  open (per `transactions.csv`). A closed day has no row at all —
  including store 18's 110-day closure (2016-08-15–12-02).
- **Rossmann does not densify.** A missing (store, date) pair
  (33,120 inside the stores' own date ranges -- refurbishment
  closures) gets no row at all. This is the opposite choice from
  Favorita's zero-fill, and it is deliberate: Rossmann's source
  already has one row per store per day, so a missing pair means the
  store was not operating, not that it sold 0.
- **The two fact tables must never be joined on sales.** Rossmann
  `sales_eur` is revenue in euros; Favorita `units_sold` is a count
  of items. They are different units, different countries, different
  years, different granularities. The shared warehouse is a shared
  roof, not a shared table.
- **Oil price is one national series**, forward-filled over weekends
  and holidays; it is a weak proxy for local cost pressure.
- **Holiday mapping is rule-based** (National > Regional > Local for
  Favorita; StateHoliday codes a/b/c for Rossmann); a mislabelled
  locale would mislabel the event.
- **Subsets, not full datasets**: Favorita 8 of 54 stores, 30 of
  4,100 items, top sellers only; Rossmann is the full train file but
  ends 2015-07-31 and its test holdout has no sales values.
