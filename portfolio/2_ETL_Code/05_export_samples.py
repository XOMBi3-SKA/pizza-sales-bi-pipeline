"""
05_export_samples.py
Writes the Folder 4 evidence files:
  raw_data_sample.xlsx      first 300 rows of each source, as extracted,
                            plus the source rows the cleaning rules touched
  cleaned_data_sample.xlsx  rows from each warehouse table, chosen so the
                            sample includes rows the DQ rules flagged
  dq_rule_summary.csv       every rule result from the latest run
  validation_results.csv    every post load check from the latest run
Run after run_pipeline.py.
"""
import pandas as pd

import config
from etl_utils import connect, get_logger, latest_run

log = get_logger()
N = 300


def main():
    stg = connect(config.STAGING_DB)
    wh = connect(config.WAREHOUSE_DB)
    run_id = latest_run(wh)
    config.EXAMPLES_DIR.mkdir(exist_ok=True)

    issues = pd.read_sql("SELECT rule_id, record_key FROM dq_issue_log WHERE run_id = ?",
                         wh, params=(run_id,))
    early = ",".join(issues.loc[issues.rule_id == "R08", "record_key"])
    bulk = ",".join(issues.loc[issues.rule_id == "R09", "record_key"].head(40))
    raw_q = {
        "orders_first300": f"SELECT * FROM raw_orders LIMIT {N}",
        "orders_flagged_R08_R09": f"SELECT * FROM raw_orders WHERE order_id IN ({early},{bulk})",
        "order_details_first300": f"SELECT * FROM raw_order_details LIMIT {N}",
        "pizzas": "SELECT * FROM raw_pizzas",
        "pizza_types": "SELECT * FROM raw_pizza_types",
        "us_holidays": "SELECT * FROM raw_us_holidays",
    }
    with pd.ExcelWriter(config.EXAMPLES_DIR / "raw_data_sample.xlsx") as xw:
        for sheet, q in raw_q.items():
            pd.read_sql(q, stg).to_excel(xw, sheet_name=sheet[:31], index=False)

    queries = {
        "fact_order_flagged": f"SELECT * FROM fact_order WHERE dq_flags IS NOT NULL LIMIT {N}",
        "fact_order_clean": f"SELECT * FROM fact_order WHERE dq_flags IS NULL LIMIT {N}",
        "fact_order_line": f"SELECT * FROM fact_order_line LIMIT {N}",
        "dim_pizza": "SELECT * FROM dim_pizza",
        "dim_ingredient": "SELECT * FROM dim_ingredient",
        "bridge_pizza_ingredient": "SELECT * FROM bridge_pizza_ingredient LIMIT 300",
        "dim_date_holidays_closed": "SELECT * FROM dim_date WHERE is_public_holiday = 1 "
                                    "OR holiday_name IS NOT NULL OR is_trading_day = 0",
        "dim_date": f"SELECT * FROM dim_date LIMIT {N}",
        "dim_time": "SELECT * FROM dim_time WHERE minute = 0 OR time_key = -1",
    }
    with pd.ExcelWriter(config.EXAMPLES_DIR / "cleaned_data_sample.xlsx") as xw:
        for sheet, q in queries.items():
            pd.read_sql(q, wh).to_excel(xw, sheet_name=sheet[:31], index=False)

    pd.read_sql("SELECT rule_id, source_table, description, action, rows_affected "
                "FROM dq_rule_summary WHERE run_id = ? ORDER BY rule_id", wh, params=(run_id,)
                ).to_csv(config.EXAMPLES_DIR / "dq_rule_summary.csv", index=False)
    pd.read_sql("SELECT check_name, expected, actual, status FROM etl_validation "
                "WHERE run_id = ?", wh, params=(run_id,)
                ).to_csv(config.EXAMPLES_DIR / "validation_results.csv", index=False)
    log.info(f"Samples written to {config.EXAMPLES_DIR}")


if __name__ == "__main__":
    main()
