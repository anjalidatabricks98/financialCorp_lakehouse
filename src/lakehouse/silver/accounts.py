from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.silver.helpers import flag_orphans


def transform(df: DataFrame, customers: DataFrame) -> DataFrame:
    df = (
        df.withColumn("current_balance", F.coalesce("current_balance", F.lit(0.0)))
        .withColumn("available_balance", F.coalesce("available_balance", F.lit(0.0)))
        .withColumn("account_status", F.coalesce("account_status", F.lit("Unknown")))
        # Negative balances are invalid: flag them instead of silently fixing them
        .withColumn("has_invalid_balance", (F.col("current_balance") < 0) | (F.col("available_balance") < 0))
    )
    return flag_orphans(df, customers, "customer_id", "is_orphaned_customer")
