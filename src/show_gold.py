from spark_session import get_spark_session
from config import GOLD_PATH
from io_utils import read_data


def show_gold():
    spark = get_spark_session()

    tables = [
        "doctor_performance",
        "revenue_by_branch",
        "city_patient_summary",
        "appointment_status_summary",
        "treatment_summary",
        "payment_status_summary",
        "monthly_revenue",
        "patient_gender_summary",
        "insurance_revenue",
        "overall_kpi",
    ]

    for table in tables:
        print(f"\n===== {table} =====")

        df = read_data(spark, GOLD_PATH / table)
        df.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    show_gold()