from pathlib import Path

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# =========================================================
# STORAGE FORMAT
# =========================================================
# Supported formats:
#
# csv
# parquet
# delta
#
# Example:
# STORAGE_FORMAT = "csv"
# STORAGE_FORMAT = "parquet"
# STORAGE_FORMAT = "delta"
# =========================================================

STORAGE_FORMAT = "delta"

# =========================================================
# DATA PATHS
# =========================================================

DATA_PATH = PROJECT_ROOT / "data"

RAW_PATH = DATA_PATH / "raw"

BRONZE_PATH = DATA_PATH / "bronze"

SILVER_PATH = DATA_PATH / "silver"

GOLD_PATH = DATA_PATH / "gold"

REJECTED_PATH = DATA_PATH / "rejected"

ARCHIVE_PATH = DATA_PATH / "archive"

# =========================================================
# LOG PATHS
# =========================================================

LOG_PATH = PROJECT_ROOT / "logs"

# =========================================================
# APPLICATION CONFIG
# =========================================================

APP_NAME = "Hospital Multi Format Medallion Pipeline"

APP_ENV = "local"

# =========================================================
# SPARK CONFIG
# =========================================================

SPARK_MASTER = "local[*]"

SPARK_SHUFFLE_PARTITIONS = "2"

SPARK_ADAPTIVE_ENABLED = "true"

SPARK_SERIALIZER = "org.apache.spark.serializer.KryoSerializer"

# =========================================================
# AIRFLOW CONFIG
# =========================================================

AIRFLOW_DAG_ID = "hospital_medallion_pipeline"

AIRFLOW_SCHEDULE = "*/2 * * * *"

# =========================================================
# DATASETS
# =========================================================

RAW_DATASETS = [
    "patients",
    "doctors",
    "appointments",
    "treatments",
    "billing",
]

# =========================================================
# CREATE REQUIRED DIRECTORIES
# =========================================================

RAW_PATH.mkdir(parents=True, exist_ok=True)

BRONZE_PATH.mkdir(parents=True, exist_ok=True)

SILVER_PATH.mkdir(parents=True, exist_ok=True)

GOLD_PATH.mkdir(parents=True, exist_ok=True)

REJECTED_PATH.mkdir(parents=True, exist_ok=True)

ARCHIVE_PATH.mkdir(parents=True, exist_ok=True)

LOG_PATH.mkdir(parents=True, exist_ok=True)