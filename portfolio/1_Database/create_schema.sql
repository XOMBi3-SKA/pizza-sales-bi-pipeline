-- =====================================================================
-- create_schema.sql
-- Pizza Place Sales data warehouse (SQLite)
-- Shahriar Kabir Adib, MBI807B (Business Intelligence and Data Warehousing)
--
-- Design: Kimball fact constellation. Two facts share the conformed
-- date and time dimensions:
--   fact_order_line  grain = one pizza (type and size) on one order
--   fact_order       grain = one order (the till ticket)
-- dim_pizza holds type, category and size together (one row per menu
-- item), so the model stays a star rather than a snowflake.
-- bridge_pizza_ingredient resolves the many to many link between
-- pizzas and ingredients.
-- Every dimension has an Unknown member with key -1, so a fact row is
-- never dropped for a missing lookup.
-- 03_load.py runs this whole file inside one transaction.
-- =====================================================================

PRAGMA foreign_keys = ON;

DROP VIEW IF EXISTS vw_monthly_sales;
DROP VIEW IF EXISTS vw_pizza_performance;
DROP VIEW IF EXISTS vw_hourly_pattern;
DROP VIEW IF EXISTS vw_ingredient_usage;
DROP TABLE IF EXISTS bridge_pizza_ingredient;
DROP TABLE IF EXISTS fact_order_line;
DROP TABLE IF EXISTS fact_order;
DROP TABLE IF EXISTS dim_ingredient;
DROP TABLE IF EXISTS dim_pizza;
DROP TABLE IF EXISTS dim_time;
DROP TABLE IF EXISTS dim_date;

-- ---------------------------------------------------------------------
-- DIMENSIONS
-- ---------------------------------------------------------------------

CREATE TABLE dim_date (
    date_key           INTEGER PRIMARY KEY,      -- yyyymmdd, -1 = Unknown
    full_date          TEXT NOT NULL,
    year               INTEGER NOT NULL,
    quarter            INTEGER NOT NULL,
    month              INTEGER NOT NULL,
    month_name         TEXT NOT NULL,
    month_short        TEXT NOT NULL,
    year_month         TEXT NOT NULL,
    week_of_year       INTEGER,
    day_of_month       INTEGER,
    day_of_week        INTEGER,                  -- 1 = Monday
    day_name           TEXT NOT NULL,
    day_short          TEXT NOT NULL,
    is_weekend         INTEGER,
    season             TEXT NOT NULL,            -- northern hemisphere (US)
    is_public_holiday  INTEGER NOT NULL DEFAULT 0,   -- R15
    holiday_name       TEXT,
    state_observance   TEXT,
    is_trading_day     INTEGER NOT NULL DEFAULT 1    -- R16
);

CREATE TABLE dim_time (
    time_key        INTEGER PRIMARY KEY,         -- hhmm (0 to 2359), -1 = Unknown
    time_label      TEXT NOT NULL,               -- '11:38'
    hour            INTEGER,
    minute          INTEGER,
    hour_label      TEXT NOT NULL,               -- '11:00'
    daypart         TEXT NOT NULL,               -- R07
    daypart_order   INTEGER NOT NULL,
    is_trading_hour INTEGER                      -- R08
);

CREATE TABLE dim_pizza (
    pizza_key         INTEGER PRIMARY KEY,
    pizza_id          TEXT NOT NULL UNIQUE,      -- natural key, e.g. 'hawaiian_m'
    pizza_type_id     TEXT NOT NULL,
    pizza_name        TEXT NOT NULL,
    pizza_short_name  TEXT NOT NULL,
    category          TEXT NOT NULL,
    size_code         TEXT NOT NULL,
    size_label        TEXT NOT NULL,             -- R10
    size_order        INTEGER NOT NULL,
    menu_price        REAL,                      -- USD, R11
    ingredient_count  INTEGER,
    sizes_offered     INTEGER
);

CREATE TABLE dim_ingredient (
    ingredient_key    INTEGER PRIMARY KEY,
    ingredient_name   TEXT NOT NULL UNIQUE,      -- R01, R04
    ingredient_group  TEXT NOT NULL,             -- R05
    listed_on_menu    INTEGER NOT NULL           -- 0 = only implied (R03)
);

-- ---------------------------------------------------------------------
-- FACTS
-- ---------------------------------------------------------------------

CREATE TABLE fact_order (
    order_key            INTEGER PRIMARY KEY,    -- order_id from the till
    order_date_key       INTEGER NOT NULL REFERENCES dim_date(date_key),
    order_time_key       INTEGER NOT NULL REFERENCES dim_time(time_key),
    line_count           INTEGER NOT NULL,
    pizza_count          INTEGER NOT NULL,
    order_revenue        REAL NOT NULL,
    distinct_categories  INTEGER NOT NULL,
    order_size_band      TEXT NOT NULL,          -- R09
    is_bulk_order        INTEGER NOT NULL,       -- R09
    is_out_of_hours      INTEGER NOT NULL,       -- R08
    dq_flags             TEXT
);

CREATE TABLE fact_order_line (
    order_line_key   INTEGER PRIMARY KEY,        -- order_details_id
    order_id         INTEGER NOT NULL,           -- degenerate dimension (ticket number)
    order_date_key   INTEGER NOT NULL REFERENCES dim_date(date_key),
    order_time_key   INTEGER NOT NULL REFERENCES dim_time(time_key),
    pizza_key        INTEGER NOT NULL REFERENCES dim_pizza(pizza_key),
    quantity         INTEGER NOT NULL,
    unit_price       REAL,
    line_revenue     REAL,                       -- R14
    dq_flags         TEXT
);

CREATE TABLE bridge_pizza_ingredient (
    pizza_key        INTEGER NOT NULL REFERENCES dim_pizza(pizza_key),
    ingredient_key   INTEGER NOT NULL REFERENCES dim_ingredient(ingredient_key),
    is_implicit      INTEGER NOT NULL,           -- 1 = added by R03
    allocation_weight REAL NOT NULL,             -- 1 / ingredients on that pizza
    PRIMARY KEY (pizza_key, ingredient_key)
);

CREATE INDEX ix_line_date  ON fact_order_line(order_date_key);
CREATE INDEX ix_line_pizza ON fact_order_line(pizza_key);
CREATE INDEX ix_line_order ON fact_order_line(order_id);
CREATE INDEX ix_order_date ON fact_order(order_date_key);
CREATE INDEX ix_bridge_ing ON bridge_pizza_ingredient(ingredient_key);

-- ---------------------------------------------------------------------
-- ETL METADATA (kept between runs)
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS etl_run (
    run_id       TEXT PRIMARY KEY,
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    status       TEXT
);

CREATE TABLE IF NOT EXISTS etl_step_log (
    log_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT NOT NULL,
    step           TEXT NOT NULL,
    object_name    TEXT NOT NULL,
    rows_in        INTEGER,
    rows_out       INTEGER,
    rows_rejected  INTEGER,
    message        TEXT,
    logged_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_source_manifest (
    run_id        TEXT NOT NULL,
    source_name   TEXT NOT NULL,
    file_name     TEXT NOT NULL,
    origin        TEXT NOT NULL,
    row_count     INTEGER NOT NULL,
    column_count  INTEGER NOT NULL,
    md5           TEXT NOT NULL,
    extracted_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_rule_summary (
    run_id         TEXT NOT NULL,
    rule_id        TEXT NOT NULL,
    source_table   TEXT NOT NULL,
    description    TEXT NOT NULL,
    action         TEXT NOT NULL,
    rows_affected  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_issue_log (
    run_id        TEXT NOT NULL,
    rule_id       TEXT NOT NULL,
    source_table  TEXT NOT NULL,
    record_key    TEXT NOT NULL,
    detail        TEXT
);

CREATE TABLE IF NOT EXISTS etl_validation (
    run_id      TEXT NOT NULL,
    check_name  TEXT NOT NULL,
    expected    TEXT,
    actual      TEXT,
    status      TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- REPORTING VIEWS
-- ---------------------------------------------------------------------

CREATE VIEW vw_monthly_sales AS
SELECT d.year_month, d.month_name,
       COUNT(DISTINCT f.order_key)              AS orders,
       SUM(f.pizza_count)                       AS pizzas_sold,
       ROUND(SUM(f.order_revenue), 2)           AS revenue,
       ROUND(SUM(f.order_revenue) / COUNT(*), 2) AS avg_order_value,
       COUNT(DISTINCT f.order_date_key)         AS trading_days
FROM fact_order f JOIN dim_date d ON d.date_key = f.order_date_key
GROUP BY d.year_month, d.month_name;

CREATE VIEW vw_pizza_performance AS
SELECT p.pizza_short_name, p.category, p.size_label,
       SUM(l.quantity)                 AS pizzas_sold,
       ROUND(SUM(l.line_revenue), 2)   AS revenue
FROM fact_order_line l JOIN dim_pizza p ON p.pizza_key = l.pizza_key
GROUP BY p.pizza_short_name, p.category, p.size_label;

CREATE VIEW vw_hourly_pattern AS
SELECT d.day_name, d.day_of_week, t.hour, t.daypart,
       COUNT(*)                        AS orders,
       ROUND(SUM(f.order_revenue), 2)  AS revenue
FROM fact_order f
JOIN dim_date d ON d.date_key = f.order_date_key
JOIN dim_time t ON t.time_key = f.order_time_key
GROUP BY d.day_name, d.day_of_week, t.hour, t.daypart;

CREATE VIEW vw_ingredient_usage AS
SELECT i.ingredient_name, i.ingredient_group,
       SUM(l.quantity)                                  AS pizzas_containing,
       ROUND(SUM(l.line_revenue * b.allocation_weight), 2) AS allocated_revenue
FROM fact_order_line l
JOIN bridge_pizza_ingredient b ON b.pizza_key = l.pizza_key
JOIN dim_ingredient i ON i.ingredient_key = b.ingredient_key
GROUP BY i.ingredient_name, i.ingredient_group;
