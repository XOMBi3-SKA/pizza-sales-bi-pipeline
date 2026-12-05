# Pizza Place Sales: ETL Pipeline, Data Warehouse and Power BI Dashboard

An end to end business intelligence project on one year (2015) of till data from a US pizza restaurant. Raw CSV files go through a Python ETL pipeline into a SQLite data warehouse (fact constellation schema), and a Power BI report sits on top.

Built by **Shahriar Kabir Adib** for MBI807B Business Intelligence and Data Warehousing, Master of Business Informatics (Business Analytics), Yoobee Colleges, Auckland.

![Executive overview](portfolio/3_Dashboards/screenshots/01_executive_overview.png)

## Headline numbers (2015)

| Revenue | Orders | Pizzas sold | Avg order value | Pizzas per order |
|---|---|---|---|---|
| $818K | 21,350 | 49,574 | $38.31 | 2.32 |

## What the project covers

| Stage | What I built | Where |
|---|---|---|
| Extract | Reads five source files, each with its own encoding, into a staging database | `portfolio/2_ETL_Code/01_extract.py` |
| Transform | Cleans and conforms the data, builds date, time, pizza and ingredient dimensions, adds US public holidays from the Nager.Date API | `02_transform.py` |
| Load | Creates the warehouse from `create_schema.sql` and loads facts and dimensions with keys and constraints | `03_load.py`, `portfolio/1_Database/` |
| Validate | Data quality rules and reconciliation checks, logged to CSV | `04_validate.py`, `portfolio/4_Data_Examples/` |
| Report | Six page Power BI report: executive overview, peak trading, menu performance, ingredients, data quality, order drill through | `portfolio/3_Dashboards/` |

The ER diagram (`er_diagram_fact_constellation.pdf`) and ETL flowchart (`etl_flowchart.pdf`) show the design.

## Dashboard pages

| | |
|---|---|
| ![Peak trading](portfolio/3_Dashboards/screenshots/02_peak_trading.png) | ![Menu performance](portfolio/3_Dashboards/screenshots/03_menu_performance.png) |
| ![Ingredients](portfolio/3_Dashboards/screenshots/04_ingredients.png) | ![Data quality](portfolio/3_Dashboards/screenshots/05_data_quality.png) |

## Run it yourself

```bash
pip install -r portfolio/2_ETL_Code/requirements.txt
cd portfolio/2_ETL_Code
python run_pipeline.py
```

The raw files are already in `data/raw/`. The pipeline writes the warehouse to `portfolio/1_Database/pizza_dw.sqlite`, then the Power BI exports. Open `portfolio/3_Dashboards/pizza_sales_dashboard.pbix` in Power BI Desktop to explore the report.

## Tools

Python (pandas), SQLite, SQL, Power BI, draw.io

## Data source

Pizza Place Sales, Maven Analytics (2022), also published on [Kaggle](https://www.kaggle.com/datasets/mysarahmadbhat/pizza-place-sales). US public holidays from the [Nager.Date API](https://date.nager.at). The data belongs to its publishers and is included here for learning purposes.
