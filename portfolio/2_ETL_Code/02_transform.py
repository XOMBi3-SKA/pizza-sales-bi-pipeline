"""
02_transform.py  (cleansing + T in ETL)
Reads the raw_* staging tables, applies the business rules below and
writes conformed, analysis ready tables back to staging as cln_*.
03_load.py then moves the cln_* tables into the warehouse.

Business rules (each id appears in dq_rule_summary, dq_issue_log and
the dq_flags column of the facts, so any number on a dashboard can be
traced back to the rule that shaped it)

  R01  pizza_types.csv decoded as Windows-1252; curly quote in "'Nduja" made a plain apostrophe
  R02  Comma separated ingredient text split into one row per pizza type and ingredient
  R03  Implicit ingredients from the data dictionary made explicit: Mozzarella on every
       pizza, Tomato Sauce on every pizza that lists no other sauce
  R04  Ingredient spelling variants merged (Artichokes -> Artichoke, verdi -> Verdi)
  R05  Each ingredient given a menu group (Sauce, Cheese, Meat, Vegetable, Fruit, Herb)
  R06  Order date and time converted from text; unreadable or outside 2015 -> rejected
  R07  Day part derived from the order hour (Lunch, Afternoon, Dinner, Late evening)
  R08  Orders placed before the 11:00 opening hour -> flagged, kept
  R09  Orders of 10 or more pizzas -> flagged as bulk, kept; order size band assigned
  R10  Size codes decoded to labels (S -> Small ... XXL -> XX Large) with a sort order
  R11  Price must be a positive number and quantity a whole number of at least 1
  R12  Referential checks: order line without an order or pizza -> Unknown member;
       order without lines -> recorded
  R13  Duplicate order line id, or the same pizza twice in one order -> rejected / merged
  R14  Line revenue derived as quantity x menu price
  R15  Holiday reference (Source 2): one row per date, nationwide holidays only flag
       is_public_holiday; state-only observances kept as a note
  R16  Calendar days with no orders -> recorded as non-trading days in dim_date
"""
import sys

import numpy as np
import pandas as pd

import config
from etl_utils import DQRecorder, connect, get_logger, latest_run, log_step

log = get_logger()


def read(stg, name):
    return pd.read_sql(f"SELECT * FROM raw_{name}", stg)


def add_flag(flags, mask, rule):
    """Append a rule id to the dq_flags text of every row in mask."""
    mask = mask.values if hasattr(mask, "values") else mask
    flags[mask] = np.where(flags[mask] == "", rule, flags[mask] + ";" + rule)


def band(value, bands):
    for lo, hi, label in bands:
        if lo <= value <= hi:
            return label
    return "Unknown"


# ---------------------------------------------------------------------
# Menu: pizza types, ingredients and pizzas (sizes and prices)
# ---------------------------------------------------------------------
def build_menu(stg, dq):
    t = read(stg, "pizza_types")
    for c in ["pizza_type_id", "name", "category", "ingredients"]:
        t[c] = t[c].str.strip()

    # R01 encoding: U+2018 and U+2019 come from the Windows-1252 file
    curly = t["ingredients"].str.contains("[‘’]", regex=True)
    t["ingredients"] = t["ingredients"].str.replace("[‘’]", "'", regex=True)
    dq.record("R01", "pizza_types", "Windows-1252 curly quote replaced with apostrophe",
              "Decoded and standardised", t.loc[curly, "pizza_type_id"], detail="'Nduja Salami")

    # R02 split the ingredient text
    br = (t[["pizza_type_id", "ingredients"]]
          .assign(ingredient=t["ingredients"].str.split(","))
          .explode("ingredient"))
    br["ingredient"] = br["ingredient"].str.strip()
    br = br[br["ingredient"] != ""][["pizza_type_id", "ingredient"]]
    br["is_implicit"] = 0
    dq.record("R02", "pizza_types", "Ingredient text split into one row per ingredient",
              "Bridge rows created", count=len(br))

    # R04 spelling variants (before R03 so the sauce test sees clean names)
    variant = br["ingredient"].isin(config.INGREDIENT_FIXES)
    dq.record("R04", "pizza_types", "Ingredient spelling variant merged",
              "Renamed to standard name",
              br.loc[variant, "pizza_type_id"] + ":" + br.loc[variant, "ingredient"])
    br["ingredient"] = br["ingredient"].replace(config.INGREDIENT_FIXES)

    # R03 implicit cheese and sauce
    sauces = set(config.INGREDIENT_GROUPS["Sauce"])
    added = []
    for pt in t["pizza_type_id"]:
        listed = set(br.loc[br["pizza_type_id"] == pt, "ingredient"])
        if config.IMPLICIT_CHEESE not in listed:
            added.append((pt, config.IMPLICIT_CHEESE, 1))
        if not listed & sauces:
            added.append((pt, config.IMPLICIT_SAUCE, 1))
    add = pd.DataFrame(added, columns=["pizza_type_id", "ingredient", "is_implicit"])
    n_cheese = (add["ingredient"] == config.IMPLICIT_CHEESE).sum()
    n_sauce = (add["ingredient"] == config.IMPLICIT_SAUCE).sum()
    dq.record("R03", "pizza_types", f"Implicit ingredient added ({n_cheese} mozzarella, "
              f"{n_sauce} tomato sauce)", "Added as is_implicit = 1",
              add["pizza_type_id"] + ":" + add["ingredient"])
    br = pd.concat([br, add], ignore_index=True).drop_duplicates(["pizza_type_id", "ingredient"])

    # R05 ingredient groups
    group_of = {i: g for g, items in config.INGREDIENT_GROUPS.items() for i in items}
    ing = pd.DataFrame({"ingredient_name": sorted(br["ingredient"].unique())})
    ing["ingredient_group"] = ing["ingredient_name"].map(group_of).fillna("Other")
    other = ing["ingredient_group"] == "Other"
    dq.record("R05", "pizza_types", "Ingredient with no group in config", "Grouped as Other",
              ing.loc[other, "ingredient_name"])
    implicit_only = set(add["ingredient"]) - set(br.loc[br["is_implicit"] == 0, "ingredient"])
    ing["listed_on_menu"] = (~ing["ingredient_name"].isin(implicit_only)).astype(int)

    # R10 sizes, R11 price
    p = read(stg, "pizzas")
    for c in ["pizza_id", "pizza_type_id", "size"]:
        p[c] = p[c].str.strip()
    p["size_code"] = p["size"].str.upper()
    p["size_label"] = p["size_code"].map(lambda s: config.SIZES.get(s, ("Unknown", 9))[0])
    p["size_order"] = p["size_code"].map(lambda s: config.SIZES.get(s, ("Unknown", 9))[1])
    bad_size = p["size_label"] == "Unknown"
    dq.record("R10", "pizzas", "Size code decoded to label", "Mapped with sort order",
              count=len(p))
    if bad_size.any():
        dq.record("R10", "pizzas", "Size code not in data dictionary", "Set to Unknown",
                  p.loc[bad_size, "pizza_id"])
    p["menu_price"] = pd.to_numeric(p["price"], errors="coerce")
    bad_price = ~(p["menu_price"] > 0)
    dq.record("R11", "pizzas", "Price missing, non numeric or not above zero",
              "Price set to NULL", p.loc[bad_price, "pizza_id"])
    p.loc[bad_price, "menu_price"] = np.nan

    menu = p.merge(t[["pizza_type_id", "name", "category"]], on="pizza_type_id", how="left")
    menu["pizza_name"] = menu["name"].fillna("Unknown")
    menu["pizza_short_name"] = (menu["pizza_name"].str.replace(r"^The ", "", regex=True)
                                .str.replace(r" Pizza$", "", regex=True))
    menu["category"] = menu["category"].fillna("Unknown")
    counts = br.groupby("pizza_type_id").size()
    menu["ingredient_count"] = menu["pizza_type_id"].map(counts).fillna(0).astype(int)
    sizes_per_type = menu.groupby("pizza_type_id")["size_code"].transform("count")
    menu["sizes_offered"] = sizes_per_type
    menu = menu[["pizza_id", "pizza_type_id", "pizza_name", "pizza_short_name", "category",
                 "size_code", "size_label", "size_order", "menu_price", "ingredient_count",
                 "sizes_offered"]].sort_values(["category", "pizza_type_id", "size_order"])
    bridge = br.rename(columns={"ingredient": "ingredient_name"})
    return menu, ing, bridge


# ---------------------------------------------------------------------
# Holidays (Source 2)
# ---------------------------------------------------------------------
def build_holidays(stg, dq):
    h = read(stg, "us_holidays")
    h["global"] = h["global"].str.lower().eq("true")
    nat = h[h["global"]].groupby("date")["name"].apply(lambda s: " / ".join(sorted(set(s))))
    reg = h[~h["global"]].groupby("date")["name"].apply(lambda s: " / ".join(sorted(set(s))))
    out = pd.DataFrame({"holiday_date": sorted(set(h["date"]))})
    out["holiday_name"] = out["holiday_date"].map(nat)
    out["is_public_holiday"] = out["holiday_name"].notna().astype(int)
    out["state_observance"] = out["holiday_date"].map(reg)
    out["holiday_name"] = out["holiday_name"].fillna(out["state_observance"])
    dupes = h["date"].duplicated(keep=False)
    dq.record("R15", "us_holidays", "Several holiday rows share one date",
              "Merged to one row per date", h.loc[dupes, "date"].drop_duplicates())
    dq.record("R15", "us_holidays", "State-only observance (not nationwide)",
              "Kept as note, is_public_holiday = 0",
              out.loc[out["is_public_holiday"] == 0, "holiday_date"])
    return out


# ---------------------------------------------------------------------
# Orders and order lines
# ---------------------------------------------------------------------
def build_orders(stg, dq, menu):
    o = read(stg, "orders")
    d = read(stg, "order_details")
    o_in, d_in = len(o), len(d)

    # R06 parse date and time
    ts = pd.to_datetime(o["date"].str.strip() + " " + o["time"].str.strip(),
                        format="%Y-%m-%d %H:%M:%S", errors="coerce")
    bad = ts.isna() | (ts.dt.year != config.YEAR)
    dq.record("R06", "orders", "Order date or time unreadable or outside 2015", "Rejected",
              o.loc[bad, "order_id"])
    o = o[~bad].copy()
    o["ts"] = ts[~bad]
    o["order_id"] = o["order_id"].astype(int)
    dq.record("R06", "orders", "Order date and time converted from text", "Parsed",
              count=len(o))

    # R11 quantity, R13 duplicates
    d["quantity_n"] = pd.to_numeric(d["quantity"], errors="coerce")
    badq = ~((d["quantity_n"] >= 1) & (d["quantity_n"] % 1 == 0))
    dq.record("R11", "order_details", "Quantity missing, not whole or below 1", "Rejected",
              d.loc[badq, "order_details_id"])
    d = d[~badq].copy()
    dup_id = d["order_details_id"].duplicated()
    dq.record("R13", "order_details", "Duplicate order_details_id", "Rejected",
              d.loc[dup_id, "order_details_id"])
    d = d[~dup_id].copy()
    d["order_id"] = d["order_id"].astype(int)
    d["pizza_id"] = d["pizza_id"].str.strip()
    d["quantity"] = d["quantity_n"].astype(int)
    rep = d.duplicated(["order_id", "pizza_id"], keep="first")
    dq.record("R13", "order_details", "Same pizza on two lines of one order",
              "Merged into one line", d.loc[rep, "order_details_id"])
    if rep.any():
        qty = d.groupby(["order_id", "pizza_id"])["quantity"].transform("sum")
        d["quantity"] = qty
        d = d[~rep].copy()

    # R12 referential checks
    no_order = ~d["order_id"].isin(o["order_id"])
    dq.record("R12", "order_details", "Order line whose order_id is not in orders",
              "Kept on Unknown date", d.loc[no_order, "order_details_id"])
    no_pizza = ~d["pizza_id"].isin(menu["pizza_id"])
    dq.record("R12", "order_details", "Order line whose pizza_id is not on the menu",
              "Kept on Unknown pizza", d.loc[no_pizza, "order_details_id"])
    empty = ~o["order_id"].isin(d["order_id"])
    dq.record("R12", "orders", "Order with no order lines", "Kept, zero revenue",
              o.loc[empty, "order_id"])

    # R14 revenue
    d = d.merge(menu[["pizza_id", "menu_price"]], on="pizza_id", how="left")
    d["unit_price"] = d["menu_price"]
    d["line_revenue"] = (d["quantity"] * d["unit_price"]).round(2)
    dq.record("R14", "order_details", "Line revenue derived as quantity x menu price",
              "Calculated", count=len(d))

    # Order header measures
    agg = d.groupby("order_id").agg(line_count=("order_details_id", "count"),
                                    pizza_count=("quantity", "sum"),
                                    order_revenue=("line_revenue", "sum"))
    o = o.merge(agg, left_on="order_id", right_index=True, how="left")
    o[["line_count", "pizza_count"]] = o[["line_count", "pizza_count"]].fillna(0).astype(int)
    o["order_revenue"] = o["order_revenue"].fillna(0).round(2)
    cats = d.merge(menu[["pizza_id", "category"]], on="pizza_id").groupby("order_id")[
        "category"].nunique()
    o["distinct_categories"] = o["order_id"].map(cats).fillna(0).astype(int)

    # R07 day part, R08 opening hours, R09 bulk orders
    o["order_hour"] = o["ts"].dt.hour
    o["daypart"] = o["order_hour"].map(lambda h: band(h, config.DAYPARTS))
    dq.record("R07", "orders", "Day part derived from order hour", "Calculated", count=len(o))
    early = o["order_hour"] < config.OPENING_HOUR
    o["is_out_of_hours"] = early.astype(int)
    dq.record("R08", "orders", "Order placed before 11:00 opening hour", "Flagged, kept",
              o.loc[early, "order_id"], detail="possible pre-orders or clock error")
    bulk = o["pizza_count"] >= config.BULK_ORDER_PIZZAS
    o["is_bulk_order"] = bulk.astype(int)
    o["order_size_band"] = o["pizza_count"].map(lambda n: band(n, config.ORDER_SIZE_BANDS))
    dq.record("R09", "orders", f"Order of {config.BULK_ORDER_PIZZAS}+ pizzas",
              "Flagged as bulk, kept", o.loc[bulk, "order_id"])

    flags = np.array([""] * len(o), dtype=object)
    add_flag(flags, early, "R08")
    add_flag(flags, bulk, "R09")
    add_flag(flags, empty.reindex(o.index, fill_value=False), "R12")
    o["dq_flags"] = np.where(flags == "", None, flags)
    o["order_date"] = o["ts"].dt.strftime("%Y-%m-%d")
    o["order_time"] = o["ts"].dt.strftime("%H:%M:%S")

    # Order lines inherit the order timestamp and flags
    d = d.merge(o[["order_id", "order_date", "order_time", "dq_flags"]], on="order_id",
                how="left")
    lflags = d["dq_flags"].fillna("").values.astype(object)
    add_flag(lflags, no_order.reindex(d.index, fill_value=False) | d["order_date"].isna(), "R12")
    add_flag(lflags, d["unit_price"].isna(), "R12")
    d["dq_flags"] = np.where(lflags == "", None, lflags)
    d = d[["order_details_id", "order_id", "pizza_id", "quantity", "unit_price",
           "line_revenue", "order_date", "order_time", "dq_flags"]]
    o = o[["order_id", "order_date", "order_time", "order_hour", "daypart", "line_count",
           "pizza_count", "order_revenue", "distinct_categories", "order_size_band",
           "is_bulk_order", "is_out_of_hours", "dq_flags"]]
    return o, d, o_in, d_in


def non_trading_days(dq, orders):
    cal = pd.date_range(f"{config.YEAR}-01-01", f"{config.YEAR}-12-31").strftime("%Y-%m-%d")
    closed = sorted(set(cal) - set(orders["order_date"]))
    dq.record("R16", "orders", "Calendar day with no orders", "is_trading_day = 0", closed)
    return closed


def main():
    wh = connect(config.WAREHOUSE_DB)
    run_id = latest_run(wh)
    stg = connect(config.STAGING_DB)
    dq = DQRecorder(run_id)
    log.info(f"===== {run_id}: transform started =====")
    try:
        menu, ing, bridge = build_menu(stg, dq)
        hol = build_holidays(stg, dq)
        orders, lines, o_in, d_in = build_orders(stg, dq, menu)
        closed = non_trading_days(dq, orders)

        outputs = {"cln_pizza": menu, "cln_ingredient": ing, "cln_pizza_ingredient": bridge,
                   "cln_holiday": hol, "cln_order": orders, "cln_order_line": lines,
                   "cln_closed_day": pd.DataFrame({"closed_date": closed})}
        for name, df in outputs.items():
            df.to_sql(name, stg, if_exists="replace", index=False, chunksize=50000)
            log.info(f"TRANSFORM {name:<22} {len(df):>8,} rows")
        log_step(wh, run_id, "TRANSFORM", "cln_pizza / cln_ingredient", 96, len(menu), 0,
                 "rules R01-R05, R10-R11")
        log_step(wh, run_id, "TRANSFORM", "cln_holiday", None, len(hol), 0, "rule R15")
        log_step(wh, run_id, "TRANSFORM", "cln_order", o_in, len(orders), o_in - len(orders),
                 "rules R06-R09, R12, R16")
        log_step(wh, run_id, "TRANSFORM", "cln_order_line", d_in, len(lines),
                 d_in - len(lines), "rules R11-R14")
        dq.save(wh)
        for rule in dq.rules:
            log.info(f"  {rule[1]}  {rule[5]:>8,}  {rule[3]}")
        log.info("TRANSFORM complete")
    except Exception as exc:
        log.exception(f"TRANSFORM failed: {exc}")
        log_step(wh, run_id, "TRANSFORM", "pipeline", message=f"FAILED: {exc}")
        sys.exit(1)
    finally:
        stg.close()
        wh.close()


if __name__ == "__main__":
    main()
