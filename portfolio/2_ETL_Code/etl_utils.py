"""
etl_utils.py
Shared helpers: database connections, run ids, the text log file and
the metadata tables (etl_step_log, dq_rule_summary, dq_issue_log).
"""
import hashlib
import logging
import sqlite3
import sys
import unicodedata
from datetime import datetime

import config


def now():
    return datetime.now().isoformat(timespec="seconds")


def get_logger(name="pizza_etl"):
    """Log to the console and to logs/etl.log at the same time."""
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
        for h in (logging.StreamHandler(sys.stdout),
                  logging.FileHandler(config.LOG_DIR / "etl.log", encoding="utf-8")):
            h.setFormatter(fmt)
            logger.addHandler(h)
    return logger


def connect(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_metadata(conn):
    """Create the etl_* and dq_* tables if they are missing.
    Their DDL lives in create_schema.sql, marked with IF NOT EXISTS."""
    sql = config.SCHEMA_SQL.read_text(encoding="utf-8")
    for stmt in sql.split(";"):
        body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--"))
        if "CREATE TABLE IF NOT EXISTS" in body:
            conn.execute(body)
    conn.commit()


def start_run(conn):
    run_id = datetime.now().strftime("RUN_%Y%m%d_%H%M%S")
    conn.execute("INSERT INTO etl_run (run_id, started_at, status) VALUES (?, ?, 'RUNNING')",
                 (run_id, now()))
    conn.commit()
    return run_id


def latest_run(conn):
    row = conn.execute("SELECT run_id FROM etl_run ORDER BY started_at DESC LIMIT 1").fetchone()
    if row is None:
        raise RuntimeError("No ETL run found. Run 01_extract.py first.")
    return row[0]


def finish_run(conn, run_id, status):
    conn.execute("UPDATE etl_run SET finished_at = ?, status = ? WHERE run_id = ?",
                 (now(), status, run_id))
    conn.commit()


def log_step(conn, run_id, step, obj, rows_in=None, rows_out=None, rejected=None, message=""):
    conn.execute(
        "INSERT INTO etl_step_log (run_id, step, object_name, rows_in, rows_out, rows_rejected,"
        " message, logged_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id, step, obj, rows_in, rows_out, rejected, message, now()))
    conn.commit()


def md5_of(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def strip_accents(text):
    """Remove accents and squeeze spaces."""
    if text is None or text != text:  # None or NaN
        return None
    text = unicodedata.normalize("NFKD", str(text))
    text = "".join(c for c in text if not unicodedata.combining(c))
    return " ".join(text.lower().split())


class DQRecorder:
    """Collects data quality findings during the transform step.

    record(rule, table, description, action, keys) stores one rule with
    the keys of the rows it touched. Summaries always go to
    dq_rule_summary; row level keys go to dq_issue_log unless the rule
    touches more than ROW_LIMIT rows, in which case only the count
    is kept.
    """
    ROW_LIMIT = 5000

    def __init__(self, run_id):
        self.run_id = run_id
        self.rules = []
        self.issues = []

    def record(self, rule_id, table, description, action, keys=(), detail=None, count=None):
        keys = list(keys)
        n = count if count is not None else len(keys)
        self.rules.append((self.run_id, rule_id, table, description, action, int(n)))
        if 0 < len(keys) <= self.ROW_LIMIT:
            self.issues.extend((self.run_id, rule_id, table, str(k), detail) for k in keys)
        return n

    def save(self, conn):
        conn.execute("DELETE FROM dq_rule_summary WHERE run_id = ?", (self.run_id,))
        conn.execute("DELETE FROM dq_issue_log WHERE run_id = ?", (self.run_id,))
        conn.executemany("INSERT INTO dq_rule_summary VALUES (?, ?, ?, ?, ?, ?)", self.rules)
        conn.executemany("INSERT INTO dq_issue_log VALUES (?, ?, ?, ?, ?)", self.issues)
        conn.commit()
