"""Builds the Gold layer from a tiny Silver layer and checks keys, the Unknown member and the marts."""
from datetime import date, datetime

import pytest

from lakehouse.gold.dimensions import build_dimensions
from lakehouse.gold.facts import build_facts
from lakehouse.gold.marts import build_marts
from lakehouse.quality.checks import check_unique_keys, check_unknown_keys


def save(spark, data, schema, table):
    spark.createDataFrame(data, schema).write.mode("overwrite").saveAsTable(f"silver.{table}")


@pytest.fixture(scope="module")
def gold(spark, catalog):
    save(spark, [("C1", "Male", "Delhi", "Delhi", 1000.0, "Verified", 720, "Low", "2020-01-01", True)],
         "customer_id string, gender string, city string, state string, annual_income double, kyc_status string, "
         "credit_score int, risk_category string, customer_since string, is_active boolean",
         "streaming_silver_customers")
    save(spark, [("A1", "C1", "B1", "Savings", "Active", "2020-01-01", 500.0, 450.0, False),
                 ("A2", "C9", "B9", "Current", "Active", "2020-01-01", 900.0, 900.0, False)],
         "account_id string, customer_id string, branch_code string, account_type string, account_status string, "
         "opening_date string, current_balance double, available_balance double, has_invalid_balance boolean",
         "streaming_silver_accounts")
    save(spark, [("B1", "Main", "Urban", "X1", "South", "Mysuru", "KA", True, 10, False)],
         "branch_code string, branch_name string, branch_type string, ifsc_code string, region string, city string, "
         "state string, atm_available boolean, total_employees int, has_missing_critical_data boolean",
         "streaming_silver_branches")
    # T1 ok, T2 failed, T3 sent by an account that is not in Silver (-1 keys)
    save(spark, [("T1", "A1", "A2", datetime(2024, 3, 5, 10), "NEFT", "Mobile", "Completed", 100.0, 1.0),
                 ("T2", "A1", None, datetime(2024, 3, 6, 10), "UPI", "Mobile", "Failed", 50.0, 0.0),
                 ("T3", "A404", None, datetime(2024, 3, 7, 10), "UPI", "Web", "Completed", 25.0, 0.0)],
         "transaction_id string, from_account_id string, to_account_id string, transaction_timestamp timestamp, "
         "transaction_type string, channel string, status string, amount double, fee_amount double",
         "streaming_silver_transactions")
    save(spark, [("L1", "C1", "A1", "B1", "Car Loan", "Defaulted", date(2024, 1, 1), 1000.0, 800.0, 9.5, 50.0, 24, 0.0, 0.0),
                 ("L2", "C1", "A1", "B1", "Car Loan", "Active", date(2024, 2, 1), 2000.0, 1500.0, 10.5, 90.0, 24, 0.0, 0.0)],
         "loan_id string, customer_id string, account_id string, branch_code string, loan_type string, "
         "loan_status string, disbursement_date date, loan_amount double, outstanding_amount double, "
         "interest_rate double, emi_amount double, tenure_months int, overdue_amount double, penalty_amount double",
         "streaming_silver_loans")

    build_dimensions(spark, catalog)
    build_facts(spark, catalog)
    build_marts(spark, catalog)
    return spark


def test_each_dimension_has_one_unknown_member(gold):
    for table, key in [("dim_customer", "customer_sk"), ("dim_account", "account_sk"), ("dim_branch", "branch_sk")]:
        assert gold.table(f"gold.{table}").where(f"{key} = -1").count() == 1


def test_surrogate_keys_are_unique(gold, catalog):
    rules = {"gold.dim_customer": ["customer_sk"], "gold.dim_account": ["account_sk"],
             "gold.fact_transaction": ["transaction_id"], "gold.fact_loan": ["loan_id"]}
    assert check_unique_keys(gold, catalog, rules) == []


def test_transactions_with_missing_parents_point_to_unknown(gold):
    t = {r["transaction_id"]: r for r in gold.table("gold.fact_transaction").collect()}
    assert t["T1"]["customer_sk"] != -1 and t["T1"]["branch_sk"] != -1 and t["T1"]["to_account_sk"] != -1
    assert t["T3"]["customer_sk"] == -1 and t["T3"]["from_account_sk"] == -1 and t["T3"]["branch_sk"] == -1
    assert t["T2"]["to_account_sk"] == -1          # no receiving account
    assert t["T1"]["date_key"] == 20240305


def test_no_fact_rows_are_lost(gold):
    assert gold.table("gold.fact_transaction").count() == 3
    assert gold.table("gold.fact_loan").count() == 2
    assert gold.table("gold.fact_account_balance").count() == 2


def test_monthly_transactions_counts_every_transaction(gold):
    rows = gold.table("gold.monthly_transactions").collect()
    assert sum(r["txn_count"] for r in rows) == 3
    mobile = next(r for r in rows if r["channel"] == "Mobile")
    assert (mobile["txn_count"], mobile["failed_count"], mobile["failure_rate_pct"]) == (2, 1, 50.0)


def test_monthly_activity_excludes_unknown_customers(gold):
    rows = gold.table("gold.monthly_activity").collect()
    assert len(rows) == 1 and rows[0]["active_customers"] == 1 and rows[0]["active_accounts"] == 1


def test_branch_performance_excludes_unknown_branch(gold):
    rows = gold.table("gold.branch_performance").collect()
    assert [(r["branch_code"], r["txn_count"]) for r in rows] == [("B1", 2)]


def test_loan_portfolio_default_rate(gold):
    row = gold.table("gold.loan_portfolio").collect()[0]
    assert (row["loan_type"], row["loan_count"], row["default_rate_pct"], row["total_outstanding"]) == \
           ("Car Loan", 2, 50.0, 2300.0)


def test_customer_360_and_segments(gold):
    row = gold.table("gold.customer_360").collect()[0]
    assert row["customer_id"] == "C1" and row["account_count"] == 1 and row["total_balance"] == 500.0
    assert row["loan_count"] == 2 and row["wealth_segment"] == "Low" and row["txn_count"] == 2
    assert gold.table("gold.customer_segments").collect()[0]["customer_count"] == 1


def test_unknown_key_check_reports_failures(gold, catalog):
    failures = check_unknown_keys(gold, catalog, {"gold.fact_transaction": {"customer_sk": 10}})
    assert len(failures) == 1 and "customer_sk" in failures[0]       # 1 of 3 rows is unknown
    assert check_unknown_keys(gold, catalog, {"gold.fact_transaction": {"customer_sk": 50}}) == []


# ---------- the notebooks themselves ----------
import os
from pathlib import Path

NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks"


class FakeWidgets:
    def __init__(self, values):
        self.values = values

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class FakeDbutils:
    def __init__(self, **values):
        self.widgets = FakeWidgets(values)


def run_cells(path, spark, catalog, skip_last=False, **widgets):
    """Execute a notebook file cell by cell from its own folder, like Databricks does."""
    cells = path.read_text().split("# COMMAND ----------")
    if skip_last:
        cells = cells[:-1]
    namespace = {"spark": spark, "dbutils": FakeDbutils(catalog=catalog, **widgets)}
    old_cwd = os.getcwd()
    os.chdir(path.parent)
    try:
        for cell in cells:
            exec(compile(cell, str(path), "exec"), namespace)
    finally:
        os.chdir(old_cwd)
    return namespace


@pytest.mark.parametrize("name", ["build_dimensions", "build_facts", "build_marts"])
def test_gold_notebooks_run(gold, catalog, name):
    run_cells(NOTEBOOKS / "gold" / f"{name}.py", gold, catalog)
    assert gold.table("gold.dim_customer").count() == 2
    assert gold.table("gold.monthly_transactions").count() > 0


@pytest.mark.parametrize("path, widgets", [
    ("bronze/ingest_source.py", {"source": "customers"}),
    ("silver/transform_entity.py", {"entity": "customers"}),
    ("quality/run_quality_checks.py", {}),
    ("maintenance/optimize_and_vacuum.py", {}),
])
def test_other_notebooks_wire_up_the_package(gold, catalog, path, widgets):
    """Everything except the final call (Auto Loader, streaming MERGE, OPTIMIZE need Databricks) must run."""
    namespace = run_cells(NOTEBOOKS / path, gold, catalog, skip_last=True, **widgets)
    assert namespace["catalog"] == catalog
    last_cell = (NOTEBOOKS / path).read_text().split("# COMMAND ----------")[-1]
    import_line = next(line for line in last_cell.splitlines() if line.startswith("from lakehouse"))
    exec(import_line, {})     # the function the notebook calls can be imported
