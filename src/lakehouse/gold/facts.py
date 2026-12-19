"""Gold facts: what happened. Numbers and events come from Silver; the dimensions only supply the keys."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import gold_table, silver_table
from lakehouse.io import write_gold_table


def _key_lookups(spark, catalog: str):
    """Small tables: business key -> surrogate key."""
    customers = spark.table(gold_table(catalog, "dim_customer")).select("customer_id", "customer_sk")
    branches = spark.table(gold_table(catalog, "dim_branch")).select("branch_code", "branch_sk")
    accounts = spark.table(gold_table(catalog, "dim_account")).select("account_id", "account_sk")
    return customers, branches, accounts


def fact_transaction(spark, catalog: str) -> DataFrame:
    """One row per transaction. Customer and branch are those of the sending account."""
    customers, branches, accounts = _key_lookups(spark, catalog)
    from_accounts = spark.table(gold_table(catalog, "dim_account")).select(
        F.col("account_id").alias("from_account_id"),
        F.col("account_sk").alias("from_account_sk"),
        "customer_id", "branch_code")
    to_accounts = accounts.select(
        F.col("account_id").alias("to_account_id"),
        F.col("account_sk").alias("to_account_sk"))

    return (spark.table(silver_table(catalog, "transactions"))
            .join(from_accounts, "from_account_id", "left")
            .join(to_accounts, "to_account_id", "left")
            .join(customers, "customer_id", "left")
            .join(branches, "branch_code", "left")
            .fillna(-1, ["customer_sk", "branch_sk", "from_account_sk", "to_account_sk"])
            .withColumn("date_key", F.date_format("transaction_timestamp", "yyyyMMdd").cast("int"))
            .select("transaction_id", "date_key", "customer_sk", "branch_sk", "from_account_sk",
                    "to_account_sk", "transaction_timestamp", "transaction_type", "channel",
                    "status", "amount", "fee_amount"))


def fact_loan(spark, catalog: str) -> DataFrame:
    """One row per loan."""
    customers, branches, accounts = _key_lookups(spark, catalog)
    return (spark.table(silver_table(catalog, "loans"))
            .join(customers, "customer_id", "left")
            .join(accounts, "account_id", "left")
            .join(branches, "branch_code", "left")
            .fillna(-1, ["customer_sk", "account_sk", "branch_sk"])
            .withColumn("disbursement_date_key",
                        F.date_format("disbursement_date", "yyyyMMdd").cast("int"))
            .select("loan_id", "disbursement_date_key", "customer_sk", "account_sk", "branch_sk",
                    "loan_type", "loan_status", "loan_amount", "outstanding_amount", "interest_rate",
                    "emi_amount", "tenure_months", "overdue_amount", "penalty_amount"))


def fact_account_balance(spark, catalog: str) -> DataFrame:
    """Current balance of each account."""
    customers, branches, accounts = _key_lookups(spark, catalog)
    return (spark.table(silver_table(catalog, "accounts"))
            .join(customers, "customer_id", "left")
            .join(accounts, "account_id", "left")
            .join(branches, "branch_code", "left")
            .fillna(-1, ["customer_sk", "account_sk", "branch_sk"])
            .select("account_sk", "customer_sk", "branch_sk",
                    "current_balance", "available_balance", "has_invalid_balance"))


def build_facts(spark, catalog: str) -> None:
    write_gold_table(fact_transaction(spark, catalog), catalog, "fact_transaction")
    write_gold_table(fact_loan(spark, catalog), catalog, "fact_loan")
    write_gold_table(fact_account_balance(spark, catalog), catalog, "fact_account_balance")
