from config import STORAGE_FORMAT


def write_data(df, path):

    if STORAGE_FORMAT == "csv":

        (
            df.write
            .mode("overwrite")
            .option("header", True)
            .csv(str(path))
        )

    elif STORAGE_FORMAT == "parquet":

        (
            df.write
            .mode("overwrite")
            .parquet(str(path))
        )

    elif STORAGE_FORMAT == "delta":

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(str(path))
        )

    else:
        raise ValueError(f"Unsupported format: {STORAGE_FORMAT}")


def read_data(spark, path):

    if STORAGE_FORMAT == "csv":

        return (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(path))
        )

    elif STORAGE_FORMAT == "parquet":

        return spark.read.parquet(str(path))

    elif STORAGE_FORMAT == "delta":

        return spark.read.format("delta").load(str(path))

    else:
        raise ValueError(f"Unsupported format: {STORAGE_FORMAT}")