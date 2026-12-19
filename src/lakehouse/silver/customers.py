from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.silver.helpers import hash_pii

PII_COLUMNS = ["email", "phone", "pan_number", "aadhar_number"]


def transform(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "gender",
        F.when(F.col("gender").isin("M", "Male"), "Male")
         .when(F.col("gender").isin("F", "Female"), "Female")
         .otherwise("Unknown"),
    )
    df = (
        df.withColumn("email", F.when(F.col("email").isNull(), "UNKNOWN").otherwise(F.col("email")))
        .withColumn("kyc_status", F.when(F.col("kyc_status").isNull(), "Pending").otherwise(F.col("kyc_status")))
        .withColumn("is_credit_score_missing", F.col("credit_score").isNull())   # score stays null, flagged
    )
    return hash_pii(df, PII_COLUMNS)
