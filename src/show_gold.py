from spark_session import get_spark_session, PROJECT_ROOT


def show_gold():
    spark = get_spark_session()

    gold_path = PROJECT_ROOT / "data" / "gold"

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

        (
            spark.read
            .format("delta")
            .load(str(gold_path / table))
            .show(truncate=False)
        )

    spark.stop()


if __name__ == "__main__":
    show_gold()