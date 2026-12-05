"""
03_load.py  (L in ETL)
Rebuilds the warehouse from create_schema.sql and loads the cln_*
staging tables into it.

Steps
1. Run create_schema.sql (drops and recreates dimensions, facts and the
   bridge; ETL metadata tables are kept).
2. Build dim_date for every day of 2015 and enrich it with the holiday
   reference (R15) and the non-trading days (R16).
3. Build dim_time for every minute of the day with its day part (R07).
4. Build dim_pizza and dim_ingredient, each with an Unknown member
   (key -1), and the pizza-ingredient bridge with allocation weights.
5. Swap natural keys in both facts for surrogate keys. Any natural key
   with no match falls back to -1, so no fact row is ever dropped.
The whole load runs in one transaction: it either completes or leaves
the previous warehouse state untouched.
"""
import sys

import numpy as np
import pandas as pd

import config
from etl_utils import connect, get_logger, latest_run, log_step

log = get_logger()
U = config.UNKNOWN_KEY


def with_surrogate(df, key, unknown_row):
    """Prepend the Unknown member and number the real rows 1..n."""
    df = df.reset_index(drop=True).copy()
    df.insert(0, key, range(1, len(df) + 1))
    unknown = pd.DataFrame([{key: U, **unknown_row}])
    return pd.concat([unknown, df], ignore_index=True)


def build_dim_date(holidays, closed):
    d = pd.Series(pd.date_range(f"{config.YEAR}-01-01", f"{config.YEAR}-12-31", freq="D"))
    m = d.dt.month
    iso = d.dt.strftime("%Y-%m-%d")
    hol = holidays.set_index("holiday_date")
    out = pd.DataFrame({
        "date_key": d.dt.strftime("%Y%m%d").astype(int),
        "full_date": iso,
        "year": d.dt.year,
        "quarter": d.dt.quarter,
        "month": m,
        "month_name": d.dt.strftime("%B"),
        "month_short": d.dt.strftime("%b"),
        "year_month": d.dt.strftime("%Y-%m"),
        "week_of_year": d.dt.isocalendar().week.astype(int).values,
        "day_of_month": d.dt.day,
        "day_of_week": d.dt.day_of_week + 1,
        "day_name": d.dt.strftime("%A"),
        "day_short": d.dt.strftime("%a"),
        "is_weekend": (d.dt.day_of_week >= 5).astype(int),
        "season": np.select([m.isin([12, 1, 2]), m.isin([3, 4, 5]), m.isin([6, 7, 8])],
                            ["Winter", "Spring", "Summer"], "Autumn"),
        "is_public_holiday": iso.map(hol["is_public_holiday"]).fillna(0).astype(int),
        "holiday_name": iso.map(hol["holiday_name"]),
        "state_observance": iso.map(hol["state_observance"]),
        "is_trading_day": (~iso.isin(closed)).astype(int),
    })
    unknown = pd.DataFrame([{"date_key": U, "full_date": "1900-01-01", "year": 1900,
                             "quarter": 0, "month": 0, "month_name": "Unknown",
                             "month_short": "Unk", "year_month": "Unknown",
                             "week_of_year": None, "day_of_month": None, "day_of_week": None,
                             "day_name": "Unknown", "day_short": "Unk", "is_weekend": None,
                             "season": "Unknown", "is_public_holiday": 0,
                             "holiday_name": None, "state_observance": None,
                             "is_trading_day": 0}])
    return pd.concat([unknown, out], ignore_index=True)


def build_dim_time():
    hh, mm = np.divmod(np.arange(24 * 60), 60)
    part = [next(lbl for lo, hi, lbl in config.DAYPARTS if lo <= h <= hi) for h in hh]
    order = {lbl: i for i, (_, _, lbl) in enumerate(config.DAYPARTS, start=1)}
    out = pd.DataFrame({
        "time_key": hh * 100 + mm,
        "time_label": [f"{h:02d}:{m:02d}" for h, m in zip(hh, mm)],
        "hour": hh,
        "minute": mm,
        "hour_label": [f"{h:02d}:00" for h in hh],
        "daypart": part,
        "daypart_order": [order[p] for p in part],
        "is_trading_hour": ((hh >= config.OPENING_HOUR) & (hh <= config.CLOSING_HOUR)).astype(int),
    })
    unknown = pd.DataFrame([{"time_key": U, "time_label": "Unknown", "hour": None,
                             "minute": None, "hour_label": "Unknown", "daypart": "Unknown",
                             "daypart_order": 99, "is_trading_hour": None}])
    return pd.concat([unknown, out], ignore_index=True)


def date_key(series):
    s = pd.to_datetime(series, errors="coerce")
    return s.dt.strftime("%Y%m%d").fillna(str(U)).astype(int).values


def time_key(series):
    s = pd.to_datetime(series, format="%H:%M:%S", errors="coerce")
    return (s.dt.hour * 100 + s.dt.minute).fillna(U).astype(int).values


def lookup(frame, dim, col, key):
    m = frame[[col]].merge(dim[[col, key]], on=col, how="left")[key]
    return m.fillna(U).astype(int).values


def main():
    wh = connect(config.WAREHOUSE_DB)
    run_id = latest_run(wh)
    stg = connect(config.STAGING_DB)
    log.info(f"===== {run_id}: load started =====")
    try:
        q = lambda t: pd.read_sql(f"SELECT * FROM {t}", stg)
        menu, ing, br = q("cln_pizza"), q("cln_ingredient"), q("cln_pizza_ingredient")
        hol, orders, lines = q("cln_holiday"), q("cln_order"), q("cln_order_line")
        closed = set(q("cln_closed_day")["closed_date"])

        # ---- dimensions ----------------------------------------------
        dim_date = build_dim_date(hol, closed)
        dim_time = build_dim_time()
        dim_pizza = with_surrogate(menu, "pizza_key", {
            "pizza_id": "UNKNOWN", "pizza_type_id": "unknown", "pizza_name": "Unknown",
            "pizza_short_name": "Unknown", "category": "Unknown", "size_code": "UNK",
            "size_label": "Unknown", "size_order": 9, "menu_price": None,
            "ingredient_count": 0, "sizes_offered": 0})
        dim_ing = with_surrogate(ing, "ingredient_key", {
            "ingredient_name": "Unknown", "ingredient_group": "Unknown", "listed_on_menu": 0})

        # Bridge: pizza type -> every size of that type
        b = (dim_pizza[dim_pizza["pizza_key"] != U][["pizza_key", "pizza_type_id",
                                                     "ingredient_count"]]
             .merge(br, on="pizza_type_id")
             .merge(dim_ing[["ingredient_key", "ingredient_name"]], on="ingredient_name"))
        bridge = pd.DataFrame({
            "pizza_key": b["pizza_key"], "ingredient_key": b["ingredient_key"],
            "is_implicit": b["is_implicit"].astype(int),
            "allocation_weight": (1 / b["ingredient_count"]).round(6)})

        # ---- facts ---------------------------------------------------
        fact_order = pd.DataFrame({
            "order_key": orders["order_id"].astype(int),
            "order_date_key": date_key(orders["order_date"]),
            "order_time_key": time_key(orders["order_time"]),
        })
        for c in ["line_count", "pizza_count", "order_revenue", "distinct_categories",
                  "order_size_band", "is_bulk_order", "is_out_of_hours", "dq_flags"]:
            fact_order[c] = orders[c].values

        fact_line = pd.DataFrame({
            "order_line_key": lines["order_details_id"].astype(int),
            "order_id": lines["order_id"].astype(int),
            "order_date_key": date_key(lines["order_date"]),
            "order_time_key": time_key(lines["order_time"]),
            "pizza_key": lookup(lines, dim_pizza, "pizza_id", "pizza_key"),
        })
        for c in ["quantity", "unit_price", "line_revenue", "dq_flags"]:
            fact_line[c] = lines[c].values

        # ---- write, all or nothing -----------------------------------
        wh.executescript("BEGIN;\n" + config.SCHEMA_SQL.read_text(encoding="utf-8"))
        loads = [("dim_date", dim_date), ("dim_time", dim_time), ("dim_pizza", dim_pizza),
                 ("dim_ingredient", dim_ing), ("fact_order", fact_order),
                 ("fact_order_line", fact_line), ("bridge_pizza_ingredient", bridge)]
        for table, df in loads:
            df = df.astype(object).where(df.notna(), None)
            cols = ", ".join(df.columns)
            marks = ", ".join("?" * len(df.columns))
            wh.executemany(f"INSERT INTO {table} ({cols}) VALUES ({marks})",
                           df.itertuples(index=False, name=None))
            log.info(f"LOAD     {table:<24} {len(df):>8,} rows")
        wh.commit()
        for table, df in loads:
            log_step(wh, run_id, "LOAD", table, len(df), len(df), 0)
        log.info("LOAD complete")
    except Exception as exc:
        wh.rollback()
        log.exception(f"LOAD failed, transaction rolled back: {exc}")
        log_step(wh, run_id, "LOAD", "pipeline", message=f"FAILED: {exc}")
        sys.exit(1)
    finally:
        stg.close()
        wh.close()


if __name__ == "__main__":
    main()
