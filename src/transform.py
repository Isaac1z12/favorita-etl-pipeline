"""Transform: pure cleaning functions for the Favorita ETL pipeline.

Every function here is pure (no file or database access) so the whole
cleaning logic is unit-testable without touching real data. The rules
reproduce the retail project's loader exactly, so the mart this
pipeline builds is the same 124,007-row fact table:

- ``unit_sales`` is a float because weighed goods sell by weight
  (14,537 of 113,906 subset rows are fractional). It is rounded to
  whole units, halves rounding up. 13 fractional rows round to 0.
- Negative unit sales (3 rows) are returns; they are truncated to 0.
- A missing store x item x day means nothing was sold, so the fact
  table is densified with 0 rows -- but ONLY on days the store was
  actually open (a row exists in transactions.csv for that store and
  day). This reproduces store 18's 110-day closure (2016-08-15..12-02).
  Real sales rows are kept even on days with no transactions row.
- ``oil_price`` is forward-filled from the last known price: 186 days
  in the window have no usable price.
- ``foot_traffic`` comes from transactions.csv; sales rows on dates
  with no transactions row (342 rows, 2016-01-02..04) take the store's
  median over the window.
- ``local_event`` maps holidays_events.csv with priority
  National > Regional > Local; only Holiday / Event / Additional /
  Bridge rows count.
"""

import math
import statistics
from collections import defaultdict
from datetime import date, timedelta

from config import KEPT_HOLIDAY_TYPES, WINDOW_END, WINDOW_START


def parse_date(text):
    year, month, day = (int(part) for part in text.split("-"))
    return date(year, month, day)


def round_units(value):
    """Round a (possibly fractional) unit sale to whole units.

    Halves round up; negatives are handled by the caller (truncated
    to 0), so this function only ever sees values >= 0.
    """
    return int(math.floor(value + 0.5))


def forward_fill_oil(raw_oil, end_date=None):
    """Forward-fill the national WTI price over the window.

    ``raw_oil`` is {date_str: price_str-or-empty} from oil.csv, which
    only has rows on trading days and has 43 rows with an empty value.
    Returns ({date_str: price}, filled_days) for the window, where
    filled_days counts window days that took the last known price.
    ``end_date`` extends the fill past the locked window end (needed
    when an incremental file brings dates after 2017-08-15).
    """
    if end_date is None:
        end_date = WINDOW_END
    prices = {}
    filled_days = 0
    last_value = None
    day = parse_date("2013-01-01")
    end = parse_date(end_date)
    while day <= end:
        text = raw_oil.get(day.isoformat(), "")
        if text:
            last_value = float(text)
        if day.isoformat() >= WINDOW_START:
            if text:
                prices[day.isoformat()] = float(text)
            else:
                if last_value is None:
                    raise ValueError("no oil price known before {}".format(day))
                prices[day.isoformat()] = last_value
                filled_days += 1
        day += timedelta(days=1)
    return prices, filled_days


def store_medians(transactions):
    """Median daily transactions per store, for filling missing days.

    ``transactions`` is {(store_nbr, date_str): visits}. Returns
    {store_nbr: median visits, rounded to whole units}.
    """
    by_store = defaultdict(list)
    for (store_nbr, _), value in transactions.items():
        by_store[store_nbr].append(value)
    return {
        store_nbr: round_units(statistics.median(values))
        for store_nbr, values in by_store.items()
    }


def kept_holiday_events(holiday_rows):
    """Filter holiday rows to the types that count as a day off.

    Returns ({date_str: (has_national, {states}, {cities})},
    kept_rows, kept_dates) for rows inside the window. "Work Day" and
    "Transfer" rows are dropped: they mark a moved workday, not a day
    off.
    """
    events = defaultdict(lambda: (False, set(), set()))
    kept_rows = 0
    for row in holiday_rows:
        if row["type"] not in KEPT_HOLIDAY_TYPES:
            continue
        sale_date = row["date"]
        if sale_date < WINDOW_START or sale_date > WINDOW_END:
            continue
        kept_rows += 1
        has_national, states, cities = events[sale_date]
        if row["locale"] == "National":
            has_national = True
        elif row["locale"] == "Regional":
            states.add(row["locale_name"])
        elif row["locale"] == "Local":
            cities.add(row["locale_name"])
        events[sale_date] = (has_national, states, cities)
    return events, kept_rows, len(events)


def local_event_for(store, sale_date, events):
    """Map a store x date to National / Regional / Local / None."""
    entry = events.get(sale_date)
    if entry is None:
        return "None"
    has_national, states, cities = entry
    if has_national:
        return "National"
    if store["state"] in states:
        return "Regional"
    if store["city"] in cities:
        return "Local"
    return "None"


def window_dates(start=None, end=None):
    """Every date in [start, end] as 'YYYY-MM-DD', in order.

    Defaults to the locked window; ``end`` can extend past it when an
    incremental file brings later dates.
    """
    if start is None:
        start = WINDOW_START
    if end is None:
        end = WINDOW_END
    dates = []
    day = parse_date(start)
    last = parse_date(end)
    while day <= last:
        dates.append(day.isoformat())
        day += timedelta(days=1)
    return dates


def build_fact_rows(sales, stores, transactions, oil_prices, events,
                    medians, pairs=None, pair_floors=None):
    """Densify cleaned sales into fact rows.

    ``sales``: {(store, item, date): (unit_sales float, onpromotion str)}.
    ``stores``: {store_nbr: {city, state, ...}}.
    ``transactions``: {(store, date): visits} -- a store's open days.
    ``oil_prices`` / ``events`` / ``medians``: see above.

    ``pairs`` restricts the work to one set of (store, item) pairs
    (default: every pair present in ``sales``). ``pair_floors`` maps a
    pair to the last date already in the mart for that pair -- used by
    incremental loads, where a pair's range extends past its old last
    sale and the open days in between must be zero-filled too. Dates
    on or before a pair's floor are skipped; dates after it are built.

    Returns (fact_rows, stats) where each fact row is a dict with the
    mart columns (date, store_id, sku_id, units_sold, foot_traffic,
    oil_price, local_event, online_campaign) and stats counts
    zero_fill_rows, fractional_rows, truncated_rows, traffic_filled_rows
    and round_to_zero_rows for this batch only.
    """
    stats = {
        "zero_fill_rows": 0,
        "fractional_rows": 0,
        "truncated_rows": 0,
        "traffic_filled_rows": 0,
        "round_to_zero_rows": 0,
    }
    if pairs is None:
        pairs = sorted({(store, item) for store, item, _ in sales})
    if pair_floors is None:
        pair_floors = {}
    pair_dates = defaultdict(list)
    for store_nbr, item_nbr, sale_date in sales:
        pair_dates[(store_nbr, item_nbr)].append(sale_date)
    pair_range = {
        pair: (min(dates), max(dates)) for pair, dates in pair_dates.items()
    }
    # Densification may need dates past the locked window end when an
    # incremental file brings later sales.
    latest_sale = max(max(dates) for dates in pair_dates.values())
    all_dates = window_dates(end=max(WINDOW_END, latest_sale))

    fact_rows = []
    for (store_nbr, item_nbr) in pairs:
        store = stores[store_nbr]
        first, last = pair_range[(store_nbr, item_nbr)]
        floor = pair_floors.get((store_nbr, item_nbr))
        # Lower bound for densification: a pair's previous mart max
        # (exclusive) on incremental runs, else its first sale date.
        lower = floor if floor is not None else first
        dense_dates = set()
        for text in all_dates:
            # Zero-fill only on days the store was actually open.
            if lower < text <= last and (store_nbr, text) in transactions:
                dense_dates.add(text)
        for text in pair_dates[(store_nbr, item_nbr)]:
            dense_dates.add(text)  # keep real sales even on closed days
        for text in sorted(dense_dates):
            if floor is not None and text <= floor:
                continue
            raw = sales.get((store_nbr, item_nbr, text))
            if raw is None:
                units = 0
                promo = "False"
                stats["zero_fill_rows"] += 1
            else:
                value, promo = raw
                if value != int(value):
                    stats["fractional_rows"] += 1
                    if 0 < value < 0.5:
                        stats["round_to_zero_rows"] += 1
                if value < 0:
                    units = 0
                    stats["truncated_rows"] += 1
                else:
                    units = round_units(value)
            traffic = transactions.get((store_nbr, text))
            if traffic is None:
                traffic = medians[store_nbr]
                stats["traffic_filled_rows"] += 1
            fact_rows.append({
                "date": text,
                "store_id": store_nbr,
                "sku_id": item_nbr,
                "units_sold": units,
                "foot_traffic": traffic,
                "oil_price": round(oil_prices[text], 2),
                "local_event": local_event_for(store, text, events),
                "online_campaign": 1 if promo == "True" else 0,
            })
    return fact_rows, stats
