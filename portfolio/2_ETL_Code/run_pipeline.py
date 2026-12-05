"""
run_pipeline.py
Runs the full ETL in order and stops at the first step that fails.
Usage (from inside 2_ETL_Code):   python run_pipeline.py
"""
import subprocess
import sys
import time
from pathlib import Path

STEPS = ["01_extract.py", "02_transform.py", "03_load.py", "04_validate.py", "05_export_samples.py",
         "06_export_powerbi.py"]
HERE = Path(__file__).resolve().parent


def main():
    start = time.time()
    for step in STEPS:
        print(f"\n>>> {step}")
        result = subprocess.run([sys.executable, str(HERE / step)], cwd=HERE)
        if result.returncode != 0:
            print(f"\nPipeline stopped: {step} failed. See logs/etl.log")
            sys.exit(result.returncode)
    print(f"\nPipeline finished in {time.time() - start:.0f} seconds.")


if __name__ == "__main__":
    main()
