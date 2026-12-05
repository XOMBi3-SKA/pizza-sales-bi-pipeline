"""
01_extract.py  (E in ETL)
Reads every source file exactly as delivered and lands it, untouched,
in the staging database as raw_<name> tables.

Design choices
* Every column is read as text. Nothing is converted at this stage, so
  the staging copy is a faithful record of the source (for example the
  time "11:38:36" stays a string until the transform step parses it).
* Each file is decoded with the encoding set in config.SOURCES.
  pizza_types.csv is Windows-1252, so reading it as UTF-8 would fail on
  the curly quote in "'Nduja Salami".
* Each file gets an md5 checksum, row and column count in
  etl_source_manifest, so any later run can prove which data it used.
* The step stops with an error if a file is missing, empty or lacks a
  column the transform step depends on.
"""
import sys

import pandas as pd

import config
from etl_utils import connect, get_logger, init_metadata, log_step, md5_of, now, start_run

log = get_logger()

# Columns the transform step relies on. A missing one stops the run.
REQUIRED_COLUMNS = {
    "orders": ["order_id", "date", "time"],
    "order_details": ["order_details_id", "order_id", "pizza_id", "quantity"],
    "pizzas": ["pizza_id", "pizza_type_id", "size", "price"],
    "pizza_types": ["pizza_type_id", "name", "category", "ingredients"],
    "us_holidays": ["date", "name", "global", "counties", "types"],
}


def extract_one(name, file_name, origin, encoding, run_id, wh, stg):
    path = config.RAW_DIR / file_name
    if not path.exists():
        raise FileNotFoundError(f"{file_name} not found in {config.RAW_DIR}. "
                                "Run 00_download_sources.py or download from Kaggle.")

    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding=encoding)
    if df.empty:
        raise ValueError(f"{file_name} is empty")
    missing = [c for c in REQUIRED_COLUMNS[name] if c not in df.columns]
    if missing:
        raise ValueError(f"{file_name} is missing required columns: {missing}")

    # Empty strings become NULL so staging shows true gaps
    df = df.replace("", None)
    df.insert(0, "source_row", range(1, len(df) + 1))
    df.to_sql(f"raw_{name}", stg, if_exists="replace", index=False, chunksize=50000)

    wh.execute("INSERT INTO etl_source_manifest VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
               (run_id, name, file_name, origin, len(df), df.shape[1] - 1, md5_of(path), now()))
    log_step(wh, run_id, "EXTRACT", f"raw_{name}", len(df), len(df), 0,
             f"from {file_name} ({encoding})")
    log.info(f"EXTRACT  {name:<14} {len(df):>8,} rows  {df.shape[1] - 1:>2} cols  {encoding}")


def main():
    wh = connect(config.WAREHOUSE_DB)
    init_metadata(wh)
    run_id = start_run(wh)
    log.info(f"===== {run_id}: extract started =====")
    stg = connect(config.STAGING_DB)
    try:
        for name, (file_name, origin, encoding) in config.SOURCES.items():
            extract_one(name, file_name, origin, encoding, run_id, wh, stg)
    except Exception as exc:
        log.error(f"EXTRACT failed: {exc}")
        log_step(wh, run_id, "EXTRACT", "pipeline", message=f"FAILED: {exc}")
        wh.execute("UPDATE etl_run SET status='FAILED', finished_at=? WHERE run_id=?", (now(), run_id))
        wh.commit()
        sys.exit(1)
    finally:
        stg.close()
    log.info("EXTRACT complete")
    wh.close()


if __name__ == "__main__":
    main()
