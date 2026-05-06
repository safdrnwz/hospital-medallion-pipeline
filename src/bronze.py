from spark_session import get_spark_session, PROJECT_ROOT
from logger_config import get_logger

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

    raw_path = PROJECT_ROOT / "data" / "raw"
    bronze_path = PROJECT_ROOT / "data" / "bronze"
    bronze_path.mkdir(parents=True, exist_ok=True)

    for dataset in DATASETS:
        input_file = raw_path / f"{dataset}.csv"
        output_dir = bronze_path / dataset

        if not input_file.exists():
            raise FileNotFoundError(f"Missing raw file: {input_file}")

        logger.info(f"Reading raw CSV: {input_file}")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(input_file))
        )

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(str(output_dir))
        )

        logger.info(f"Bronze Delta table written: {output_dir}")

    spark.stop()
    logger.info("Bronze layer completed")


if __name__ == "__main__":
    run_bronze()