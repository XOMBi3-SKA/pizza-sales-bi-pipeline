"""
04_validate.py
Post load checks. Each check compares an expected value with the actual
value in the warehouse and writes PASS or FAIL to etl_validation.
Any FAIL marks the run FAILED and exits with code 1.

Check families
* Reconciliation: orders, lines, pizzas and revenue in the warehouse
  match the source (after documented rejects), so nothing was lost or
  double counted.
* Integrity: no orphan foreign keys, every fact linked to a real date,
  time and pizza.
* Domain and business logic: values inside their allowed ranges, the
  two facts agreeing with each other and the bridge weights adding up.
"""
import sys

import config
from etl_utils import connect, finish_run, get_logger, latest_run, log_step

log = get_logger()


def scalar(conn, sql):
    return conn.execute(sql).fetchone()[0]


def main():
    wh = connect(config.WAREHOUSE_DB)
    stg = connect(config.STAGING_DB)
    run_id = latest_run(wh)
    log.info(f"===== {run_id}: validation started =====")

    def rule_rows(rule, like="%"):
        return scalar(wh, f"SELECT COALESCE(SUM(rows_affected),0) FROM dq_rule_summary WHERE "
                          f"run_id='{run_id}' AND rule_id='{rule}' AND description LIKE '{like}'"
                          f" AND action IN ('Rejected')")

    src_orders = scalar(stg, "SELECT COUNT(*) FROM raw_orders")
    src_lines = scalar(stg, "SELECT COUNT(*) FROM raw_order_details")
    src_qty = scalar(stg, "SELECT SUM(CAST(quantity AS INT)) FROM raw_order_details")
    src_revenue = round(scalar(stg, """
        SELECT SUM(CAST(d.quantity AS INT) * CAST(p.price AS REAL))
        FROM raw_order_details d JOIN raw_pizzas p ON p.pizza_id = d.pizza_id"""), 2)
    src_pizzas = scalar(stg, "SELECT COUNT(*) FROM raw_pizzas")
    src_types = scalar(stg, "SELECT COUNT(*) FROM raw_pizza_types")
    order_rejects = rule_rows("R06")
    line_rejects = rule_rows("R11") + rule_rows("R13")
    closed = scalar(wh, f"SELECT rows_affected FROM dq_rule_summary WHERE run_id='{run_id}' "
                        f"AND rule_id='R16'")
    early = scalar(wh, f"SELECT rows_affected FROM dq_rule_summary WHERE run_id='{run_id}' "
                       f"AND rule_id='R08'")
    nat_holidays = scalar(stg, "SELECT COUNT(DISTINCT date) FROM raw_us_holidays "
                               "WHERE lower(global) = 'true'")

    checks = [
        # name, expected, actual sql
        ("Orders: source rows - R06 rejects = fact_order rows", src_orders - order_rejects,
         "SELECT COUNT(*) FROM fact_order"),
        ("Order lines: source rows - rejects = fact_order_line rows", src_lines - line_rejects,
         "SELECT COUNT(*) FROM fact_order_line"),
        ("Pizzas sold: source quantity = warehouse quantity", src_qty,
         "SELECT SUM(quantity) FROM fact_order_line"),
        ("Revenue: source quantity x price = warehouse line revenue", src_revenue,
         "SELECT ROUND(SUM(line_revenue), 2) FROM fact_order_line"),
        ("Menu: source pizzas + Unknown member = dim_pizza rows", src_pizzas + 1,
         "SELECT COUNT(*) FROM dim_pizza"),
        ("Menu: source pizza types = distinct types in dim_pizza", src_types,
         "SELECT COUNT(DISTINCT pizza_type_id) FROM dim_pizza WHERE pizza_key <> -1"),
        ("Calendar: 365 days + Unknown member", 366, "SELECT COUNT(*) FROM dim_date"),
        ("Clock: 1,440 minutes + Unknown member", 1441, "SELECT COUNT(*) FROM dim_time"),
        ("Non-trading days in dim_date equal R16 count", closed,
         "SELECT COUNT(*) FROM dim_date WHERE is_trading_day = 0 AND date_key <> -1"),
        ("Public holidays in dim_date equal nationwide holiday dates", nat_holidays,
         "SELECT COUNT(*) FROM dim_date WHERE is_public_holiday = 1"),
        ("Out of hours orders equal R08 count", early,
         "SELECT COUNT(*) FROM fact_order WHERE is_out_of_hours = 1"),
        ("No order on a non-trading day", 0,
         "SELECT COUNT(*) FROM fact_order f JOIN dim_date d ON d.date_key = f.order_date_key "
         "WHERE d.is_trading_day = 0"),
        ("No lines on Unknown date or time", 0,
         "SELECT COUNT(*) FROM fact_order_line WHERE order_date_key = -1 OR order_time_key = -1"),
        ("No lines on Unknown pizza", 0, "SELECT COUNT(*) FROM fact_order_line WHERE pizza_key = -1"),
        ("Foreign key check returns no violations", 0,
         "SELECT COUNT(*) FROM pragma_foreign_key_check"),
        ("Every line belongs to an order in fact_order", 0,
         "SELECT COUNT(*) FROM fact_order_line l LEFT JOIN fact_order o "
         "ON o.order_key = l.order_id WHERE o.order_key IS NULL"),
        ("Order revenue = sum of its line revenue", 0,
         "SELECT COUNT(*) FROM fact_order o JOIN (SELECT order_id, SUM(line_revenue) r "
         "FROM fact_order_line GROUP BY order_id) l ON l.order_id = o.order_key "
         "WHERE ABS(o.order_revenue - l.r) > 0.01"),
        ("Order pizza count = sum of line quantity", 0,
         "SELECT COUNT(*) FROM fact_order o JOIN (SELECT order_id, SUM(quantity) q "
         "FROM fact_order_line GROUP BY order_id) l ON l.order_id = o.order_key "
         "WHERE o.pizza_count <> l.q"),
        ("Line revenue = quantity x unit price", 0,
         "SELECT COUNT(*) FROM fact_order_line WHERE ABS(line_revenue - quantity * unit_price) "
         "> 0.01"),
        ("Unit price equals the menu price of the pizza", 0,
         "SELECT COUNT(*) FROM fact_order_line l JOIN dim_pizza p ON p.pizza_key = l.pizza_key "
         "WHERE ABS(l.unit_price - p.menu_price) > 0.001"),
        ("Quantity and price are positive", 0,
         "SELECT COUNT(*) FROM fact_order_line WHERE quantity < 1 OR unit_price <= 0"),
        ("Bridge weights add to 1 for every pizza", 0,
         "SELECT COUNT(*) FROM (SELECT pizza_key, SUM(allocation_weight) w FROM "
         "bridge_pizza_ingredient GROUP BY pizza_key) WHERE ABS(w - 1) > 0.0001"),
        ("Every pizza has mozzarella and one sauce (R03)", 0,
         "SELECT COUNT(*) FROM dim_pizza p WHERE p.pizza_key <> -1 AND ("
         "(SELECT COUNT(*) FROM bridge_pizza_ingredient b JOIN dim_ingredient i "
         " ON i.ingredient_key = b.ingredient_key WHERE b.pizza_key = p.pizza_key "
         " AND i.ingredient_name = 'Mozzarella Cheese') = 0 OR "
         "(SELECT COUNT(*) FROM bridge_pizza_ingredient b JOIN dim_ingredient i "
         " ON i.ingredient_key = b.ingredient_key WHERE b.pizza_key = p.pizza_key "
         " AND i.ingredient_group = 'Sauce') = 0)"),
        ("Every ingredient has a group (no Other)", 0,
         "SELECT COUNT(*) FROM dim_ingredient WHERE ingredient_group = 'Other'"),
        ("No ingredient name carries a curly quote (R01)", 0,
         "SELECT COUNT(*) FROM dim_ingredient WHERE ingredient_name LIKE '%' || char(8216) || '%'"),
    ]

    wh.execute("DELETE FROM etl_validation WHERE run_id = ?", (run_id,))
    failures = 0
    for name, expected, sql in checks:
        actual = scalar(wh, sql)
        ok = (abs(float(actual) - float(expected)) < 0.01) if actual is not None else False
        failures += not ok
        status = "PASS" if ok else "FAIL"
        wh.execute("INSERT INTO etl_validation VALUES (?, ?, ?, ?, ?)",
                   (run_id, name, str(expected), str(actual), status))
        log.info(f"VALIDATE {status}  {name}  (expected {expected}, got {actual})")
    wh.commit()

    log_step(wh, run_id, "VALIDATE", "warehouse", len(checks), len(checks) - failures, failures)
    finish_run(wh, run_id, "SUCCESS" if failures == 0 else "FAILED")
    log.info(f"VALIDATE complete: {len(checks) - failures}/{len(checks)} checks passed")
    stg.close()
    wh.close()
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
