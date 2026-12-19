from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    """Flatten the nested JSON columns and flag branches with missing critical data."""
    return (
        df.withColumn("city", F.col("address.city"))
        .withColumn("state", F.col("address.state"))
        .withColumn("pincode", F.col("address.pincode"))
        .withColumn("branch_email", F.col("contact_details.email"))
        .withColumn("atm_available", F.col("operational_details.atm_available"))
        .withColumn("branch_manager", F.col("staff_details.branch_manager"))
        .withColumn("total_employees", F.col("staff_details.total_employees"))
        .withColumn(
            "has_missing_critical_data",
            F.col("branch_name").isNull() | F.col("address.city").isNull() | F.col("ifsc_code").isNull(),
        )
    )
