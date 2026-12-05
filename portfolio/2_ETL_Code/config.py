"""
config.py
Central settings for the Pizza Place Sales ETL pipeline: folder paths,
source files and the reference values the transform rules use. Every
other script imports from here, so moving the project only means
editing this file.
"""
from pathlib import Path

# Folder layout -------------------------------------------------------
# <project root>/
#     data/raw/                                 source files (not zipped)
#     data/staging/staging.sqlite               landing area for extract + transform
#     portfolio/                                database, ETL code, dashboards, examples
ETL_DIR = Path(__file__).resolve().parent
PORTFOLIO_DIR = ETL_DIR.parent
PROJECT_ROOT = PORTFOLIO_DIR.parent

RAW_DIR = PROJECT_ROOT / "data" / "raw"
STAGING_DIR = PROJECT_ROOT / "data" / "staging"
STAGING_DB = STAGING_DIR / "staging.sqlite"

DB_DIR = PORTFOLIO_DIR / "1_Database"
WAREHOUSE_DB = DB_DIR / "pizza_dw.sqlite"
SCHEMA_SQL = DB_DIR / "create_schema.sql"

LOG_DIR = ETL_DIR / "logs"
EXAMPLES_DIR = PORTFOLIO_DIR / "4_Data_Examples"

# Sources -------------------------------------------------------------
# Source 1: Pizza Place Sales (Maven Analytics, 2022). One year (2015) of
#           till records from a US pizza restaurant, in four related CSV
#           files plus a data dictionary. Published on Kaggle; the same
#           files are distributed by Maven Analytics' Data Playground.
# Source 2: US public holidays 2015 from the Nager.Date public holiday
#           API (external reference data used to enrich the date dimension).
PIZZA_KAGGLE = "https://www.kaggle.com/datasets/mysarahmadbhat/pizza-place-sales"
PIZZA_ZIP_URL = "https://maven-datasets.s3.amazonaws.com/Pizza+Place+Sales/Pizza+Place+Sales.zip"
HOLIDAY_URL = "https://date.nager.at/api/v3/PublicHolidays/2015/US"
HOLIDAY_FILE = "us_public_holidays_2015.csv"

# staging table name -> (file name, origin, text encoding)
# pizza_types.csv is saved in Windows-1252, not UTF-8 (rule R01).
SOURCES = {
    "orders":        ("orders.csv", PIZZA_KAGGLE, "utf-8-sig"),
    "order_details": ("order_details.csv", PIZZA_KAGGLE, "utf-8-sig"),
    "pizzas":        ("pizzas.csv", PIZZA_KAGGLE, "utf-8-sig"),
    "pizza_types":   ("pizza_types.csv", PIZZA_KAGGLE, "cp1252"),
    "us_holidays":   (HOLIDAY_FILE, HOLIDAY_URL, "utf-8-sig"),
}
PIZZA_FILES = ["orders.csv", "order_details.csv", "pizzas.csv", "pizza_types.csv",
               "data_dictionary.csv"]

# Reference values used by transform rules ---------------------------
SIZES = {  # size code -> (label, sort order); labels from the data dictionary
    "S": ("Small", 1), "M": ("Medium", 2), "L": ("Large", 3),
    "XL": ("X Large", 4), "XXL": ("XX Large", 5),
}
CATEGORIES = ["Classic", "Chicken", "Supreme", "Veggie"]

# Ingredient spellings that name the same thing (rule R04).
INGREDIENT_FIXES = {
    "Artichokes": "Artichoke",
    "Peperoncini verdi": "Peperoncini Verdi",
}

# Ingredient groups for menu analysis (rule R05). Any ingredient not
# listed falls into "Other" and is logged so the list can be extended.
INGREDIENT_GROUPS = {
    "Sauce": ["Alfredo Sauce", "Barbecue Sauce", "Chipotle Sauce", "Pesto Sauce",
              "Thai Sweet Chilli Sauce", "Tomato Sauce"],
    "Cheese": ["Asiago Cheese", "Blue Cheese", "Brie Carre Cheese", "Feta Cheese",
               "Fontina Cheese", "Goat Cheese", "Gorgonzola Piccante Cheese", "Gouda Cheese",
               "Mozzarella Cheese", "Parmigiano Reggiano Cheese", "Provolone Cheese",
               "Ricotta Cheese", "Romano Cheese", "Smoked Gouda Cheese"],
    "Meat": ["Anchovies", "Bacon", "Barbecued Chicken", "Beef Chuck Roast", "Calabrese Salami",
             "Capocollo", "Chicken", "Chorizo Sausage", "Coarse Sicilian Salami", "Genoa Salami",
             "Italian Sausage", "Luganega Sausage", "'Nduja Salami", "Pancetta", "Pepperoni",
             "Prosciutto", "Prosciutto di San Daniele", "Sliced Ham", "Soppressata Salami"],
    "Vegetable": ["Artichoke", "Arugula", "Caramelized Onions", "Corn", "Eggplant",
                  "Friggitello Peppers", "Garlic", "Green Olives", "Green Peppers",
                  "Jalapeno Peppers", "Kalamata Olives", "Mushrooms", "Onions",
                  "Peperoncini Verdi", "Plum Tomatoes", "Red Onions", "Red Peppers", "Spinach",
                  "Sun-dried Tomatoes", "Tomatoes", "Zucchini"],
    "Fruit": ["Pears", "Pineapple"],
    "Herb": ["Cilantro", "Oregano", "Thyme"],
}
# Data dictionary: every pizza has mozzarella even if not listed, and
# tomato sauce unless another sauce is listed (rule R03).
IMPLICIT_CHEESE = "Mozzarella Cheese"
IMPLICIT_SAUCE = "Tomato Sauce"

# Trading pattern ----------------------------------------------------
# Day parts by order hour (rule R07)
DAYPARTS = [(0, 10, "Before opening"), (11, 13, "Lunch"), (14, 16, "Afternoon"),
            (17, 20, "Dinner"), (21, 23, "Late evening")]
OPENING_HOUR = 11     # earliest regular trading hour seen in the data (rule R08)
CLOSING_HOUR = 23     # orders up to 23:59 are inside trading hours

# Orders with this many pizzas or more are flagged as bulk (rule R09).
BULK_ORDER_PIZZAS = 10
ORDER_SIZE_BANDS = [(1, 1, "1 pizza"), (2, 2, "2 pizzas"), (3, 4, "3-4 pizzas"),
                    (5, 9, "5-9 pizzas"), (10, 10_000, "10+ pizzas (bulk)")]

YEAR = 2015
UNKNOWN_KEY = -1
