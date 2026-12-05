"""
06_export_powerbi.py
Publishes the warehouse tables Power BI reads into
1_Database/powerbi_export/ as UTF-8 CSV files, one per table.

Why CSV and not a live ODBC link: SQLite has no built-in Power BI
connector and the ODBC driver needs a separate install on every
machine that opens the report. Exporting the finished star schema keeps
the dashboard portable (unzip and refresh) while the warehouse itself
stays the single source: the files are rewritten on every run and the
step refuses to publish unless 04_validate.py passed.
"""
import sys

import pandas as pd

import config
from etl_utils import connect, get_logger, latest_run, log_step

log = get_logger()
EXPORT_DIR = config.DB_DIR / "powerbi_export"
TABLES = ["dim_date", "dim_time", "dim_pizza", "dim_ingredient", "bridge_pizza_ingredient",
          "fact_order", "fact_order_line"]
RUN_TABLES = ["dq_rule_summary", "etl_validation", "etl_source_manifest", "etl_step_log"]


def main():
    wh = connect(config.WAREHOUSE_DB)
    run_id = latest_run(wh)
    status = wh.execute("SELECT status FROM etl_run WHERE run_id = ?", (run_id,)).fetchone()[0]
    if status != "SUCCESS":
        log.error(f"EXPORT skipped: run {run_id} has status {status}, not SUCCESS")
        sys.exit(1)
    EXPORT_DIR.mkdir(exist_ok=True)
    for t in TABLES:
        df = pd.read_sql(f"SELECT * FROM {t}", wh)
        df.to_csv(EXPORT_DIR / f"{t}.csv", index=False, encoding="utf-8")
        log.info(f"EXPORT   {t:<24} {len(df):>8,} rows")
    for t in RUN_TABLES:
        df = pd.read_sql(f"SELECT * FROM {t} WHERE run_id = ?", wh, params=(run_id,))
        df.to_csv(EXPORT_DIR / f"{t}.csv", index=False, encoding="utf-8")
        log.info(f"EXPORT   {t:<24} {len(df):>8,} rows (run {run_id})")
    log_step(wh, run_id, "EXPORT", "powerbi_export", None, len(TABLES) + len(RUN_TABLES), 0,
             "warehouse tables written as CSV for Power BI")
    wh.close()
    log.info(f"Power BI files written to {EXPORT_DIR}")


if __name__ == "__main__":
    main()
