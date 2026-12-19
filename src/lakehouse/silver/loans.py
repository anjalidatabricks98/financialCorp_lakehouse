from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.silver.helpers import flag_orphans


def transform(df: DataFrame, customers: DataFrame, accounts: DataFrame) -> DataFrame:
    df = (
        df.withColumn("overdue_amount", F.coalesce("overdue_amount", F.lit(0.0)))
        .withColumn("penalty_amount", F.coalesce("penalty_amount", F.lit(0.0)))
        .withColumn("loan_status", F.coalesce("loan_status", F.lit("Unknown")))
    )
    df = flag_orphans(df, customers, "customer_id", "is_orphaned_customer")
    return flag_orphans(df, accounts, "account_id", "is_orphaned_account")
