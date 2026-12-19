"""Gold dimensions: who, where and when. `_sk` is the surrogate key; the row with key -1 is "Unknown"."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import silver_table
from lakehouse.io import write_gold_table


def add_unknown_member(spark, df: DataFrame, sk_col: str) -> DataFrame:
    """Add one row with key -1 and nulls elsewhere. Facts that cannot find their customer/account/branch
    point to it, so they stay visible in joins instead of silently disappearing."""
    unknown = spark.createDataFrame([(-1,)], f"{sk_col} long")
    return df.unionByName(unknown, allowMissingColumns=True)


def dim_customer(spark, catalog: str) -> DataFrame:
    df = (spark.table(silver_table(catalog, "customers"))
          .select("customer_id", "gender", "city", "state", "annual_income",
                  "kyc_status", "credit_score", "risk_category", "customer_since", "is_active")
          .withColumn("customer_sk", F.xxhash64("customer_id")))
    return add_unknown_member(spark, df, "customer_sk")


def dim_account(spark, catalog: str) -> DataFrame:
    df = (spark.table(silver_table(catalog, "accounts"))
          .select("account_id", "customer_id", "branch_code",
                  "account_type", "account_status", "opening_date")
          .withColumn("account_sk", F.xxhash64("account_id")))
    return add_unknown_member(spark, df, "account_sk")


def dim_branch(spark, catalog: str) -> DataFrame:
    df = (spark.table(silver_table(catalog, "branches"))
          .select("branch_code", "branch_name", "branch_type", "ifsc_code", "region",
                  "city", "state", "atm_available", "total_employees", "has_missing_critical_data")
          .withColumn("branch_sk", F.xxhash64("branch_code")))
    return add_unknown_member(spark, df, "branch_sk")


def dim_date(spark) -> DataFrame:
    return (spark.sql("SELECT explode(sequence(DATE'2000-01-01', DATE'2050-12-31')) AS full_date")
            .select(F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
                    "full_date",
                    F.year("full_date").alias("year"),
                    F.quarter("full_date").alias("quarter"),
                    F.month("full_date").alias("month"),
                    F.date_format("full_date", "MMM").alias("month_name")))


def build_dimensions(spark, catalog: str) -> None:
    write_gold_table(dim_customer(spark, catalog), catalog, "dim_customer")
    write_gold_table(dim_account(spark, catalog), catalog, "dim_account")
    write_gold_table(dim_branch(spark, catalog), catalog, "dim_branch")
    write_gold_table(dim_date(spark), catalog, "dim_date")
