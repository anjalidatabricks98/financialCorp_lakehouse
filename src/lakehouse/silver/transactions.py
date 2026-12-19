from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.silver.helpers import flag_orphans


def transform(df: DataFrame, accounts: DataFrame) -> DataFrame:
    df = (
        df.withColumn("status", F.coalesce("status", F.lit("Unknown")))
        .withColumn("fee_amount", F.coalesce("fee_amount", F.lit(0.0)))
        .withColumn("exchange_rate", F.coalesce("exchange_rate", F.lit(1.0)))
    )
    df = flag_orphans(df, accounts.select(F.col("account_id").alias("from_account_id")),
                      "from_account_id", "is_orphaned_from_account")
    # A transaction without a receiving account (for example a cash withdrawal) is not an orphan
    return flag_orphans(df, accounts.select(F.col("account_id").alias("to_account_id")),
                        "to_account_id", "is_orphaned_to_account", allow_null=True)
