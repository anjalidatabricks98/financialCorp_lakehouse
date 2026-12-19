from pyspark.sql import functions as F

from lakehouse.silver import accounts, branches, customers, loans, transactions
from lakehouse.silver.helpers import dedup_exact, flag_orphans, hash_pii


def rows(df, *cols):
    return [tuple(r[c] for c in cols) for r in df.collect()]


def test_hash_pii_masks_values_and_keeps_nulls(spark):
    df = spark.createDataFrame([("a@x.com",), (None,)], "email string")
    out = hash_pii(df, ["email"]).collect()
    assert out[0]["email"] != "a@x.com" and len(out[0]["email"]) == 64
    assert out[1]["email"] is None


def test_dedup_keeps_latest_row(spark):
    df = spark.createDataFrame([("C1", 1), ("C1", 3), ("C2", 2)], "id string, version int")
    out = dedup_exact(df, ["id"], order_by_col="version")
    assert sorted(rows(out, "id", "version")) == [("C1", 3), ("C2", 2)]


def test_flag_orphans_flags_but_does_not_drop(spark):
    df = spark.createDataFrame([("A1", "C1"), ("A2", "C9")], "account_id string, customer_id string")
    valid = spark.createDataFrame([("C1",)], "customer_id string")
    out = flag_orphans(df, valid, "customer_id", "is_orphan")
    assert sorted(rows(out, "account_id", "is_orphan")) == [("A1", False), ("A2", True)]
    assert out.columns == ["account_id", "customer_id", "is_orphan"]


def test_flag_orphans_allow_null(spark):
    df = spark.createDataFrame([("T1", None), ("T2", "A9")], "id string, to_id string")
    valid = spark.createDataFrame([("A1",)], "to_id string")
    strict = flag_orphans(df, valid, "to_id", "o")
    lenient = flag_orphans(df, valid, "to_id", "o", allow_null=True)
    assert dict(rows(strict, "id", "o")) == {"T1": True, "T2": True}
    assert dict(rows(lenient, "id", "o")) == {"T1": False, "T2": True}


def test_customers_standardise_mask_and_flag(spark):
    df = spark.createDataFrame(
        [("C1", "M", "a@x.com", "111", "PAN1", 1, "Verified", 700),
         ("C2", None, None, None, None, None, None, None)],
        "customer_id string, gender string, email string, phone string, pan_number string, "
        "aadhar_number int, kyc_status string, credit_score int")
    out = {r["customer_id"]: r for r in customers.transform(df).collect()}
    assert out["C1"]["gender"] == "Male" and out["C2"]["gender"] == "Unknown"
    assert out["C1"]["email"] != "a@x.com"                      # masked
    assert out["C2"]["kyc_status"] == "Pending"                 # business rule for missing KYC
    assert out["C2"]["is_credit_score_missing"] and not out["C1"]["is_credit_score_missing"]
    assert out["C2"]["credit_score"] is None                    # not imputed


def test_accounts_flag_invalid_balance_and_orphan_customer(spark):
    df = spark.createDataFrame(
        [("A1", "C1", 100.0, 100.0, "Active"), ("A2", "C9", -5.0, None, None)],
        "account_id string, customer_id string, current_balance double, available_balance double, account_status string")
    valid = spark.createDataFrame([("C1",)], "customer_id string")
    out = {r["account_id"]: r for r in accounts.transform(df, valid).collect()}
    assert out["A2"]["has_invalid_balance"] and not out["A1"]["has_invalid_balance"]
    assert out["A2"]["is_orphaned_customer"] and not out["A1"]["is_orphaned_customer"]
    assert out["A2"]["available_balance"] == 0.0 and out["A2"]["account_status"] == "Unknown"


def test_transactions_defaults_and_orphan_flags(spark):
    df = spark.createDataFrame(
        [("T1", "A1", None, None, None, None), ("T2", "A9", "A8", "Failed", 2.0, 1.1)],
        "transaction_id string, from_account_id string, to_account_id string, status string, "
        "fee_amount double, exchange_rate double")
    valid = spark.createDataFrame([("A1",)], "account_id string")
    out = {r["transaction_id"]: r for r in transactions.transform(df, valid).collect()}
    assert out["T1"]["status"] == "Unknown" and out["T1"]["fee_amount"] == 0.0 and out["T1"]["exchange_rate"] == 1.0
    assert not out["T1"]["is_orphaned_from_account"] and not out["T1"]["is_orphaned_to_account"]
    assert out["T2"]["is_orphaned_from_account"] and out["T2"]["is_orphaned_to_account"]


def test_loans_flags_both_references(spark):
    df = spark.createDataFrame([("L1", "C1", "A9", None, None, None)],
        "loan_id string, customer_id string, account_id string, overdue_amount double, "
        "penalty_amount double, loan_status string")
    cust = spark.createDataFrame([("C1",)], "customer_id string")
    acc = spark.createDataFrame([("A1",)], "account_id string")
    row = loans.transform(df, cust, acc).collect()[0]
    assert not row["is_orphaned_customer"] and row["is_orphaned_account"]
    assert row["loan_status"] == "Unknown" and row["overdue_amount"] == 0.0


def test_branches_are_flattened(spark):
    df = spark.read.json(spark.sparkContext.parallelize([
        '{"branch_code":"B1","branch_name":"Main","ifsc_code":"X1","address":{"city":"Mysuru","state":"KA","pincode":"570001"},'
        '"contact_details":{"email":"b@x.com"},"operational_details":{"atm_available":true},'
        '"staff_details":{"branch_manager":"Ravi","total_employees":12}}',
        '{"branch_code":"B2","branch_name":null,"ifsc_code":"X2","address":{"city":"Pune","state":"MH","pincode":"411001"},'
        '"contact_details":{"email":"c@x.com"},"operational_details":{"atm_available":false},'
        '"staff_details":{"branch_manager":"Asha","total_employees":8}}']))
    out = {r["branch_code"]: r for r in branches.transform(df).collect()}
    assert out["B1"]["city"] == "Mysuru" and out["B1"]["total_employees"] == 12 and out["B1"]["atm_available"]
    assert not out["B1"]["has_missing_critical_data"] and out["B2"]["has_missing_critical_data"]
