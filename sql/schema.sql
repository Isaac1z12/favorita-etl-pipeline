-- Favorita warehouse schema: staging layer, mart layer, run history.
--
-- Staging mirrors the source files as they arrived (typed, deduped by
-- extract). The mart is the cleaned, densified model: dimensions plus
-- one fact row per store x item x open day. pipeline_runs records
-- every run so the watermark and the checks are auditable.

CREATE TABLE IF NOT EXISTS stg_sales (
    date TEXT NOT NULL,
    store_nbr INTEGER NOT NULL,
    item_nbr INTEGER NOT NULL,
    unit_sales REAL NOT NULL,
    onpromotion TEXT NOT NULL,
    PRIMARY KEY (date, store_nbr, item_nbr)
);

CREATE TABLE IF NOT EXISTS stg_stores (
    store_nbr INTEGER PRIMARY KEY,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    store_format TEXT NOT NULL,
    cluster INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_items (
    item_nbr INTEGER PRIMARY KEY,
    family TEXT NOT NULL,
    class INTEGER NOT NULL,
    perishable INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_oil (
    date TEXT PRIMARY KEY,
    dcoilwtico REAL
);

CREATE TABLE IF NOT EXISTS stg_holidays_events (
    date TEXT NOT NULL,
    type TEXT NOT NULL,
    locale TEXT NOT NULL,
    locale_name TEXT NOT NULL,
    description TEXT NOT NULL,
    transferred TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_transactions (
    date TEXT NOT NULL,
    store_nbr INTEGER NOT NULL,
    transactions INTEGER NOT NULL,
    PRIMARY KEY (date, store_nbr)
);

CREATE TABLE IF NOT EXISTS dim_store (
    store_id INTEGER PRIMARY KEY,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    store_format TEXT NOT NULL,
    cluster INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_product (
    sku_id INTEGER PRIMARY KEY,
    category TEXT NOT NULL,
    perishable INTEGER NOT NULL,
    class INTEGER NOT NULL,
    base_daily_units REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_daily_sales (
    date TEXT NOT NULL,
    store_id INTEGER NOT NULL,
    sku_id INTEGER NOT NULL,
    units_sold INTEGER NOT NULL,
    foot_traffic INTEGER NOT NULL,
    oil_price REAL NOT NULL,
    local_event TEXT NOT NULL,
    online_campaign INTEGER NOT NULL,
    PRIMARY KEY (date, store_id, sku_id)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    mode TEXT NOT NULL,
    rows_extracted INTEGER,
    rows_staged INTEGER,
    rows_mart INTEGER,
    zero_fill_rows INTEGER,
    checks_passed INTEGER,
    checks_failed INTEGER,
    duration_seconds REAL,
    watermark_date TEXT,
    status TEXT NOT NULL
);
