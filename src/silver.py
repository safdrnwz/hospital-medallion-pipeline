from pyspark.sql.functions import (
    col,
    trim,
    lower,
    upper,
    regexp_replace,
    when,
    to_date,
)

from spark_session import get_spark_session
from logger_config import get_logger

from config import (
    BRONZE_PATH,
    SILVER_PATH,
)

from io_utils import (
    read_data,
    write_data,
)

logger = get_logger("silver")


def clean_string_columns(df):

    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":

            name = field.name

            df = df.withColumn(name, trim(col(name)))

            df = df.withColumn(
                name,
                when(
                    (col(name) == "") |
                    lower(col(name)).isin(
                        "null",
                        "none",
                        "nan",
                        "na"
                    ),
                    None,
                ).otherwise(col(name)),
            )

    return df


def clean_numeric_column(
    df,
    column_name,
    data_type="double"
):

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            regexp_replace(
                col(column_name).cast("string"),
                "[^0-9.-]",
                "",
            ).cast(data_type),
        )

    return df


def clean_phone_column(df, column_name):

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            regexp_replace(
                col(column_name).cast("string"),
                "[^0-9]",
                "",
            ),
        )

        df = df.withColumn(
            column_name,
            when(
                col(column_name) == "",
                None
            ).otherwise(col(column_name)),
        )

    return df


def clean_email_column(df, column_name):

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            lower(trim(col(column_name)))
        )

        df = df.withColumn(
            column_name,
            when(
                col(column_name) == "",
                None
            ).otherwise(col(column_name)),
        )

    return df


def clean_date_column(df, column_name):

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            when(
                to_date(
                    col(column_name),
                    "yyyy-MM-dd"
                ).isNotNull(),
                to_date(
                    col(column_name),
                    "yyyy-MM-dd"
                ),
            )
            .when(
                to_date(
                    col(column_name),
                    "dd-MM-yyyy"
                ).isNotNull(),
                to_date(
                    col(column_name),
                    "dd-MM-yyyy"
                ),
            )
            .otherwise(None),
        )

    return df


def run_silver():

    spark = get_spark_session()

    SILVER_PATH.mkdir(
        parents=True,
        exist_ok=True
    )

    logger.info("Reading bronze datasets")

    patients = read_data(
        spark,
        BRONZE_PATH / "patients"
    )

    doctors = read_data(
        spark,
        BRONZE_PATH / "doctors"
    )

    appointments = read_data(
        spark,
        BRONZE_PATH / "appointments"
    )

    treatments = read_data(
        spark,
        BRONZE_PATH / "treatments"
    )

    billing = read_data(
        spark,
        BRONZE_PATH / "billing"
    )

    # Patients

    patients = clean_string_columns(patients)

    patients = clean_date_column(
        patients,
        "date_of_birth"
    )

    patients = clean_date_column(
        patients,
        "registration_date"
    )

    patients = clean_phone_column(
        patients,
        "contact_number"
    )

    patients = clean_email_column(
        patients,
        "email"
    )

    patients = (
        patients
        .dropDuplicates(["patient_id"])
        .filter(col("patient_id").isNotNull())
    )

    patients = patients.withColumn(
        "gender",
        when(
            upper(col("gender")).isin("M", "MALE"),
            "Male"
        )
        .when(
            upper(col("gender")).isin("F", "FEMALE"),
            "Female"
        )
        .otherwise("Unknown"),
    )

    # Doctors

    doctors = clean_string_columns(doctors)

    doctors = clean_phone_column(
        doctors,
        "phone_number"
    )

    doctors = clean_email_column(
        doctors,
        "email"
    )

    doctors = clean_numeric_column(
        doctors,
        "years_experience",
        "int"
    )

    doctors = (
        doctors
        .dropDuplicates(["doctor_id"])
        .filter(col("doctor_id").isNotNull())
    )

    doctors = doctors.withColumn(
        "years_experience",
        when(
            col("years_experience").isNull(),
            0
        )
        .when(
            col("years_experience") < 0,
            0
        )
        .otherwise(col("years_experience")),
    )

    # Appointments

    appointments = clean_string_columns(
        appointments
    )

    appointments = clean_date_column(
        appointments,
        "appointment_date"
    )

    appointments = (
        appointments
        .dropDuplicates(["appointment_id"])
        .filter(col("appointment_id").isNotNull())
        .filter(col("patient_id").isNotNull())
        .filter(col("doctor_id").isNotNull())
    )

    appointments = appointments.withColumn(
        "status",
        when(
            lower(col("status")).isin(
                "completed",
                "complete",
                "done"
            ),
            "Completed"
        )
        .when(
            lower(col("status")).isin(
                "cancelled",
                "canceled"
            ),
            "Cancelled"
        )
        .when(
            lower(col("status")).isin(
                "scheduled",
                "booked"
            ),
            "Scheduled"
        )
        .otherwise("Unknown"),
    )

    # Treatments

    treatments = clean_string_columns(
        treatments
    )

    treatments = clean_date_column(
        treatments,
        "treatment_date"
    )

    treatments = clean_numeric_column(
        treatments,
        "cost",
        "double"
    )

    treatments = (
        treatments
        .dropDuplicates(["treatment_id"])
        .filter(col("treatment_id").isNotNull())
        .filter(col("appointment_id").isNotNull())
    )

    treatments = treatments.withColumn(
        "cost",
        when(
            col("cost").isNull(),
            0.0
        )
        .when(
            col("cost") < 0,
            0.0
        )
        .otherwise(col("cost")),
    )

    # Billing

    billing = clean_string_columns(
        billing
    )

    billing = clean_date_column(
        billing,
        "bill_date"
    )

    billing = clean_numeric_column(
        billing,
        "amount",
        "double"
    )

    billing = (
        billing
        .dropDuplicates(["bill_id"])
        .filter(col("bill_id").isNotNull())
        .filter(col("patient_id").isNotNull())
    )

    billing = billing.withColumn(
        "amount",
        when(
            col("amount").isNull(),
            0.0
        )
        .when(
            col("amount") < 0,
            0.0
        )
        .otherwise(col("amount")),
    )

    billing = billing.withColumn(
        "payment_status",
        when(
            lower(col("payment_status")).isin(
                "paid",
                "complete",
                "completed"
            ),
            "Paid"
        )
        .when(
            lower(col("payment_status")).isin(
                "unpaid",
                "pending",
                "due"
            ),
            "Unpaid"
        )
        .otherwise("Unknown"),
    )

    # Fact table

    fact_appointments = (
        appointments
        .join(
            treatments,
            "appointment_id",
            "left"
        )
        .join(
            billing.select(
                "patient_id",
                "bill_id",
                "amount",
                "payment_status",
                "bill_date",
                "payment_method",
            ),
            "patient_id",
            "left",
        )
        .dropDuplicates()
    )

    logger.info("Writing silver datasets")

    write_data(
        patients,
        SILVER_PATH / "dim_patients"
    )

    write_data(
        doctors,
        SILVER_PATH / "dim_doctors"
    )

    write_data(
        fact_appointments,
        SILVER_PATH / "fact_appointments"
    )

    spark.stop()

    logger.info("Silver layer completed")


if __name__ == "__main__":
    run_silver()