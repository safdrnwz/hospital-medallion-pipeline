from pyspark.sql.functions import (
    count,
    sum,
    avg,
    month,
    year,
    desc,
    col,
    lit,
    to_date,
)

from spark_session import get_spark_session, PROJECT_ROOT
from logger_config import get_logger

logger = get_logger("gold")


def add_missing_column(df, column_name, default_value=None):
    if column_name not in df.columns:
        df = df.withColumn(column_name, lit(default_value))

    return df


def run_gold():
    spark = get_spark_session()

    silver = PROJECT_ROOT / "data" / "silver"
    gold = PROJECT_ROOT / "data" / "gold"
    gold.mkdir(parents=True, exist_ok=True)

    logger.info("Reading silver Delta tables")

    fact = spark.read.format("delta").load(str(silver / "fact_appointments"))
    doctors = spark.read.format("delta").load(str(silver / "dim_doctors"))
    patients = spark.read.format("delta").load(str(silver / "dim_patients"))

    fact = add_missing_column(fact, "appointment_id", None)
    fact = add_missing_column(fact, "patient_id", None)
    fact = add_missing_column(fact, "doctor_id", None)
    fact = add_missing_column(fact, "treatment_id", None)
    fact = add_missing_column(fact, "treatment_type", "Unknown")
    fact = add_missing_column(fact, "appointment_date", None)
    fact = add_missing_column(fact, "status", "Unknown")
    fact = add_missing_column(fact, "amount", 0.0)
    fact = add_missing_column(fact, "cost", 0.0)
    fact = add_missing_column(fact, "payment_status", "Unknown")

    doctors = add_missing_column(doctors, "doctor_id", None)
    doctors = add_missing_column(doctors, "first_name", "Unknown")
    doctors = add_missing_column(doctors, "last_name", "Unknown")
    doctors = add_missing_column(doctors, "specialization", "Unknown")
    doctors = add_missing_column(doctors, "hospital_branch", "Unknown")

    patients = add_missing_column(patients, "patient_id", None)
    patients = add_missing_column(patients, "city", "Unknown")
    patients = add_missing_column(patients, "gender", "Unknown")
    patients = add_missing_column(patients, "insurance_provider", "Unknown")

    fact = fact.withColumn("amount", col("amount").cast("double"))
    fact = fact.withColumn("cost", col("cost").cast("double"))
    fact = fact.withColumn("appointment_date", to_date(col("appointment_date")))

    logger.info("Creating gold KPI Delta tables")

    doctor_performance = (
        fact.join(doctors, "doctor_id", "left")
        .groupBy(
            "doctor_id",
            "first_name",
            "last_name",
            "specialization",
            "hospital_branch",
        )
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("total_revenue"),
            avg("amount").alias("avg_revenue_per_appointment"),
        )
        .orderBy(desc("total_revenue"))
    )

    revenue_by_branch = (
        fact.join(doctors, "doctor_id", "left")
        .groupBy("hospital_branch")
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("total_revenue"),
        )
        .orderBy(desc("total_revenue"))
    )

    city_patient_summary = (
        fact.join(patients, "patient_id", "left")
        .groupBy("city")
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("total_revenue"),
        )
        .orderBy(desc("total_appointments"))
    )

    appointment_status_summary = (
        fact.groupBy("status")
        .agg(count("appointment_id").alias("total_appointments"))
        .orderBy(desc("total_appointments"))
    )

    treatment_summary = (
        fact.groupBy("treatment_type")
        .agg(
            count("treatment_id").alias("total_treatments"),
            sum("cost").alias("total_treatment_cost"),
            avg("cost").alias("avg_treatment_cost"),
        )
        .orderBy(desc("total_treatments"))
    )

    payment_status_summary = (
        fact.groupBy("payment_status")
        .agg(
            count("appointment_id").alias("total_records"),
            sum("amount").alias("total_amount"),
        )
        .orderBy(desc("total_amount"))
    )

    monthly_revenue = (
        fact.withColumn("year", year("appointment_date"))
        .withColumn("month", month("appointment_date"))
        .groupBy("year", "month")
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("monthly_revenue"),
        )
        .orderBy("year", "month")
    )

    patient_gender_summary = (
        fact.join(patients, "patient_id", "left")
        .groupBy("gender")
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("total_revenue"),
        )
        .orderBy(desc("total_appointments"))
    )

    insurance_revenue = (
        fact.join(patients, "patient_id", "left")
        .groupBy("insurance_provider")
        .agg(
            count("appointment_id").alias("total_appointments"),
            sum("amount").alias("total_revenue"),
        )
        .orderBy(desc("total_revenue"))
    )

    overall_kpi = fact.agg(
        count("appointment_id").alias("total_appointments"),
        count("patient_id").alias("total_patient_records"),
        sum("amount").alias("total_revenue"),
        avg("amount").alias("avg_bill_amount"),
        sum("cost").alias("total_treatment_cost"),
    )

    outputs = {
        "doctor_performance": doctor_performance,
        "revenue_by_branch": revenue_by_branch,
        "city_patient_summary": city_patient_summary,
        "appointment_status_summary": appointment_status_summary,
        "treatment_summary": treatment_summary,
        "payment_status_summary": payment_status_summary,
        "monthly_revenue": monthly_revenue,
        "patient_gender_summary": patient_gender_summary,
        "insurance_revenue": insurance_revenue,
        "overall_kpi": overall_kpi,
    }

    for name, df in outputs.items():
        output_path = gold / name

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(str(output_path))
        )

        logger.info(f"Gold Delta table written: {output_path}")

    spark.stop()
    logger.info("Gold layer completed")


if __name__ == "__main__":
    run_gold()