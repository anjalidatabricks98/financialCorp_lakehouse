"""Gold marts: ready-made summary tables for dashboards. Each one joins a fact to the dimensions it needs."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import gold_table
from lakehouse.io import write_gold_table

def is_failed():
    """1 for a failed transaction, else 0. A function, so no Spark session is needed at import time."""
    return (F.col("status") == "Failed").cast("int")


def monthly_transactions(spark, catalog: str) -> DataFrame:
    return (spark.table(gold_table(catalog, "fact_transaction"))
            .join(spark.table(gold_table(catalog, "dim_date")), "date_key")
            .groupBy("year", "quarter", "month", "month_name", "channel")
            .agg(F.count("*").alias("txn_count"),
                 F.sum(is_failed()).alias("failed_count"),
                 F.round(F.avg(is_failed()) * 100, 2).alias("failure_rate_pct"),
                 F.sum("amount").alias("total_amount")))


def monthly_activity(spark, catalog: str) -> DataFrame:
    """Customers and accounts that sent at least one transaction in the month.
    Transactions with an unknown account or customer (key -1) are not counted."""
    return (spark.table(gold_table(catalog, "fact_transaction"))
            .where("from_account_sk <> -1 AND customer_sk <> -1")
            .join(spark.table(gold_table(catalog, "dim_date")), "date_key")
            .groupBy("year", "month", "month_name")
            .agg(F.countDistinct("customer_sk").alias("active_customers"),
                 F.countDistinct("from_account_sk").alias("active_accounts")))


def branch_performance(spark, catalog: str) -> DataFrame:
    """Transactions whose account has no known branch (key -1) cannot be assigned, so they are excluded."""
    return (spark.table(gold_table(catalog, "fact_transaction"))
            .where("branch_sk <> -1")
            .join(spark.table(gold_table(catalog, "dim_branch")), "branch_sk")
            .groupBy("branch_code", "branch_name", "branch_type", "region", "city", "state")
            .agg(F.count("*").alias("txn_count"),
                 F.sum(is_failed()).alias("failed_count"),
                 F.round(F.avg(is_failed()) * 100, 2).alias("failure_rate_pct"),
                 F.sum("amount").alias("total_amount")))


def loan_portfolio(spark, catalog: str) -> DataFrame:
    dim_branch = spark.table(gold_table(catalog, "dim_branch")).select("branch_sk", "region")
    return (spark.table(gold_table(catalog, "fact_loan"))
            .join(dim_branch, "branch_sk")
            .fillna("Unknown", ["region"])
            .groupBy("loan_type", "region")
            .agg(F.count("*").alias("loan_count"),
                 F.round(F.avg((F.col("loan_status") == "Defaulted").cast("int")) * 100, 2)
                  .alias("default_rate_pct"),
                 F.sum("loan_amount").alias("total_loan_amount"),
                 F.sum("outstanding_amount").alias("total_outstanding"),
                 F.round(F.avg("interest_rate"), 2).alias("avg_interest_rate")))


def customer_360(spark, catalog: str) -> DataFrame:
    """One row per customer. The wealth limits and the 90-day activity rule are example rules."""
    fact_transaction = spark.table(gold_table(catalog, "fact_transaction"))
    fact_loan = spark.table(gold_table(catalog, "fact_loan"))
    fact_balance = spark.table(gold_table(catalog, "fact_account_balance"))
    dim_account = spark.table(gold_table(catalog, "dim_account"))
    dim_customer = spark.table(gold_table(catalog, "dim_customer"))

    accounts_summary = (fact_balance
        .join(dim_account.select("account_sk", "account_type"), "account_sk")
        .groupBy("customer_sk")
        .agg(F.count("*").alias("account_count"),
             F.countDistinct("account_type").alias("account_types_held"),
             F.sum("current_balance").alias("total_balance")))

    loans_summary = (fact_loan.groupBy("customer_sk")
        .agg(F.count("*").alias("loan_count"),
             F.sum("outstanding_amount").alias("loan_outstanding")))

    activity_summary = (fact_transaction.groupBy("customer_sk")
        .agg(F.count("*").alias("txn_count"),
             F.avg("amount").alias("avg_txn_amount"),
             F.median("amount").alias("median_txn_amount"),
             F.max(F.to_date("transaction_timestamp")).alias("last_txn_date")))

    latest_date = fact_transaction.agg(F.max(F.to_date("transaction_timestamp"))).first()[0]

    return (dim_customer
            .where("customer_sk <> -1")
            .join(accounts_summary, "customer_sk", "left")
            .join(loans_summary, "customer_sk", "left")
            .join(activity_summary, "customer_sk", "left")
            .fillna(0, ["account_count", "account_types_held", "total_balance",
                        "loan_count", "loan_outstanding", "txn_count"])
            .withColumn("wealth_segment",
                F.when(F.col("total_balance") >= 1000000, "High")
                 .when(F.col("total_balance") >= 250000, "Medium")
                 .otherwise("Low"))
            .withColumn("activity_segment",
                F.when(F.col("last_txn_date") >= F.date_sub(F.lit(latest_date), 90), "Active")
                 .otherwise("Inactive")))


def customer_segments(spark, catalog: str) -> DataFrame:
    return (spark.table(gold_table(catalog, "customer_360"))
            .groupBy("state", "risk_category", "wealth_segment", "activity_segment")
            .agg(F.count("*").alias("customer_count"),
                 F.round(F.avg("credit_score"), 0).alias("avg_credit_score"),
                 F.sum("total_balance").alias("total_balance")))


def build_marts(spark, catalog: str) -> None:
    write_gold_table(monthly_transactions(spark, catalog), catalog, "monthly_transactions")
    write_gold_table(monthly_activity(spark, catalog), catalog, "monthly_activity")
    write_gold_table(branch_performance(spark, catalog), catalog, "branch_performance")
    write_gold_table(loan_portfolio(spark, catalog), catalog, "loan_portfolio")
    write_gold_table(customer_360(spark, catalog), catalog, "customer_360")
    # customer_segments reads the customer_360 table written just above
    write_gold_table(customer_segments(spark, catalog), catalog, "customer_segments")
