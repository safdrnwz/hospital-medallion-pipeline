from spark_session import get_spark_session
from logger_config import get_logger
from config import RAW_PATH, BRONZE_PATH
from io_utils import write_data

logger = get_logger("bronze")

DATASETS = [
    "patients",
    "doctors",
    "appointments",
    "treatments",
    "billing",
]


def run_bronze():
    spark = get_spark_session()

    BRONZE_PATH.mkdir(parents=True, exist_ok=True)

    for dataset in DATASETS:
        input_file = RAW_PATH / f"{dataset}.csv"
        output_dir = BRONZE_PATH / dataset

        if not input_file.exists():
            raise FileNotFoundError(f"Missing raw file: {input_file}")

        logger.info(f"Reading raw CSV: {input_file}")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(input_file))
        )

        write_data(df, output_dir)

        logger.info(f"Bronze table written: {output_dir}")

    spark.stop()
    logger.info("Bronze layer completed")


if __name__ == "__main__":
    run_bronze()