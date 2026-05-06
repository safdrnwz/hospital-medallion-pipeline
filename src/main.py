from bronze import run_bronze
from silver import run_silver
from gold import run_gold


if __name__ == "__main__":
    print("Running Bronze Delta Layer...")
    run_bronze()

    print("Running Silver Delta Layer...")
    run_silver()

    print("Running Gold Delta Layer...")
    run_gold()

    print("Delta Pipeline Completed Successfully")