from bronze import run_bronze
from silver import run_silver
from gold import run_gold
from config import STORAGE_FORMAT


if __name__ == "__main__":
    print(f"Running Hospital Medallion Pipeline in {STORAGE_FORMAT.upper()} mode")

    print("Running Bronze Layer...")
    run_bronze()

    print("Running Silver Layer...")
    run_silver()

    print("Running Gold Layer...")
    run_gold()

    print("Pipeline completed successfully")