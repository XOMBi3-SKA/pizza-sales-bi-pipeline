"""
00_download_sources.py
Optional helper. Fetches any missing source file into data/raw/.

Pizza Place Sales: published on Kaggle (needs a login), so this script
pulls the identical zip that Maven Analytics distributes and unpacks the
four CSV files and the data dictionary. You can instead download the
dataset from Kaggle and unzip it into data/raw/.
US public holidays: the Nager.Date API returns JSON; the script flattens
it to a CSV so the extract step treats every source the same way.
"""
import csv
import io
import json
import shutil
import urllib.request
import zipfile

import config
from etl_utils import get_logger

log = get_logger()


def fetch(url, attempts=3):
    for attempt in range(1, attempts + 1):
        log.info(f"Downloading {url} (attempt {attempt})")
        try:
            with urllib.request.urlopen(url, timeout=120) as resp:
                data = resp.read()
                expected = int(resp.headers.get("Content-Length", 0))
            if expected and len(data) != expected:
                raise IOError(f"got {len(data)} of {expected} bytes")
            return data
        except Exception as exc:
            log.warning(f"Download failed: {exc}")
    raise RuntimeError(f"Could not download {url} after {attempts} attempts")


def get_pizza_files():
    missing = [f for f in config.PIZZA_FILES if not (config.RAW_DIR / f).exists()]
    if not missing:
        log.info("Found      Pizza Place Sales files")
        return
    with zipfile.ZipFile(io.BytesIO(fetch(config.PIZZA_ZIP_URL))) as z:
        for member in z.namelist():
            name = member.rsplit("/", 1)[-1]
            if name in config.PIZZA_FILES:
                with z.open(member) as src, open(config.RAW_DIR / name, "wb") as out:
                    shutil.copyfileobj(src, out)
                log.info(f"Unpacked   {name}")


def get_holidays():
    target = config.RAW_DIR / config.HOLIDAY_FILE
    if target.exists():
        log.info(f"Found      {config.HOLIDAY_FILE}")
        return
    rows = json.loads(fetch(config.HOLIDAY_URL))
    cols = ["date", "localName", "name", "countryCode", "global", "counties", "types"]
    with open(target, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow([r["date"], r["localName"], r["name"], r["countryCode"], r["global"],
                        ";".join(r["counties"] or []), ";".join(r["types"] or [])])
    log.info(f"Saved      {config.HOLIDAY_FILE} ({len(rows)} rows)")


def main():
    config.RAW_DIR.mkdir(parents=True, exist_ok=True)
    get_pizza_files()
    get_holidays()
    log.info("All source files present.")


if __name__ == "__main__":
    main()
