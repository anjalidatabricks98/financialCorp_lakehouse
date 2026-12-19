# Data dictionary

Generated from the real table schemas. Catalog: the `catalog` bundle variable (default `practice_project`).

## Gold layer (`<catalog>.gold`)

| Table | Kind | Description |
|---|---|---|
| [`dim_customer`](#dim_customer) | Dimension | One row per customer, plus the Unknown row. No names or contact details. |
| [`dim_account`](#dim_account) | Dimension | One row per account, plus the Unknown row. |
| [`dim_branch`](#dim_branch) | Dimension | One row per branch, plus the Unknown row. |
| [`dim_date`](#dim_date) | Dimension | One row per calendar day, 2000-01-01 to 2050-12-31. |
| [`fact_transaction`](#fact_transaction) | Fact | One row per transaction. Customer and branch are those of the sending account. |
| [`fact_loan`](#fact_loan) | Fact | One row per loan. |
| [`fact_account_balance`](#fact_account_balance) | Fact | One row per account: its current balance. |
| [`monthly_transactions`](#monthly_transactions) | Mart | Transactions, failures and amounts per month and channel. Every transaction is counted. |
| [`monthly_activity`](#monthly_activity) | Mart | Customers and accounts that sent money each month. Unknown customers and accounts are not counted. |
| [`branch_performance`](#branch_performance) | Mart | Transactions, failure rate and amount per branch. Transactions with an unknown branch are excluded. |
| [`loan_portfolio`](#loan_portfolio) | Mart | Loans, default rate and amounts per loan type and region. |
| [`customer_360`](#customer_360) | Mart | One row per customer with accounts, loans and transaction activity. |
| [`customer_segments`](#customer_segments) | Mart | Customers grouped by state, risk, wealth segment and activity segment. |

### dim_customer

*Dimension.* One row per customer, plus the Unknown row. No names or contact details.

| Column | Type | Description |
|---|---|---|
| `customer_id` | string | Bank's own customer ID (business key). |
| `gender` | string | Male, Female or Unknown (standardised in Silver). |
| `city` | string | City. |
| `state` | string | State. |
| `annual_income` | double | Declared annual income. |
| `kyc_status` | string | Know-your-customer status. Missing values became Pending in Silver. |
| `credit_score` | int | Credit score. Null when missing (not imputed). |
| `risk_category` | string | Risk category as supplied in the source data. |
| `customer_since` | date | Date the customer joined. |
| `is_active` | boolean | Active flag as supplied in the source data. |
| `customer_sk` | bigint | Surrogate key: xxhash64 of customer_id. **-1 = Unknown customer.** |

### dim_account

*Dimension.* One row per account, plus the Unknown row.

| Column | Type | Description |
|---|---|---|
| `account_id` | string | Bank's own account ID (business key). |
| `customer_id` | string | Bank's own customer ID (business key). |
| `branch_code` | string | Bank's own branch code (business key). |
| `account_type` | string | Savings, Current, Salary, Fixed Deposit or Recurring Deposit. |
| `account_status` | string | Active, Closed, Dormant or Frozen. Missing became Unknown. |
| `opening_date` | string | Date the account was opened. |
| `account_sk` | bigint | Surrogate key: xxhash64 of account_id. **-1 = Unknown account.** |

### dim_branch

*Dimension.* One row per branch, plus the Unknown row.

| Column | Type | Description |
|---|---|---|
| `branch_code` | string | Bank's own branch code (business key). |
| `branch_name` | string | Branch name. |
| `branch_type` | string | Branch type. |
| `ifsc_code` | string | Branch IFSC code. |
| `region` | string | Region of the branch. |
| `city` | string | City. |
| `state` | string | State. |
| `atm_available` | boolean | Whether the branch has an ATM. |
| `total_employees` | bigint | Number of staff at the branch. |
| `has_missing_critical_data` | boolean | True when branch name, city or IFSC code is missing. |
| `branch_sk` | bigint | Surrogate key: xxhash64 of branch_code. **-1 = Unknown branch.** |

### dim_date

*Dimension.* One row per calendar day, 2000-01-01 to 2050-12-31.

| Column | Type | Description |
|---|---|---|
| `date_key` | int | Date as a number, yyyyMMdd (for example 20240305). Joins to dim_date. |
| `full_date` | date | The calendar date. |
| `year` | int | Calendar year. |
| `quarter` | int | Quarter (1-4). |
| `month` | int | Month number (1-12). Use it to sort. |
| `month_name` | string | Month abbreviation (Jan, Feb, ...). Use it as a label. |

### fact_transaction

*Fact.* One row per transaction. Customer and branch are those of the sending account.

| Column | Type | Description |
|---|---|---|
| `transaction_id` | string | Bank's own transaction ID (business key). |
| `date_key` | int | Date as a number, yyyyMMdd (for example 20240305). Joins to dim_date. |
| `customer_sk` | bigint | Surrogate key: xxhash64 of customer_id. **-1 = Unknown customer.** |
| `branch_sk` | bigint | Surrogate key: xxhash64 of branch_code. **-1 = Unknown branch.** |
| `from_account_sk` | bigint | Sending account (dim_account). -1 = account not found. |
| `to_account_sk` | bigint | Receiving account (dim_account). -1 = no receiving account or not found. |
| `transaction_timestamp` | timestamp | When the transaction happened. |
| `transaction_type` | string | Type of transaction: Credit, Debit, Transfer, Salary Credit, Bill Payment, Online Purchase, ATM Withdrawal, Interest Credit. |
| `channel` | string | Channel used: ATM, Branch, Mobile App, NEFT, Online Banking, POS, RTGS or UPI. |
| `status` | string | Completed, Failed, Pending, Cancelled or Unknown. |
| `amount` | double | Transaction amount. |
| `fee_amount` | double | Fee charged. Missing became 0. |

### fact_loan

*Fact.* One row per loan.

| Column | Type | Description |
|---|---|---|
| `loan_id` | string | Bank's own loan ID (business key). |
| `disbursement_date_key` | int | Date the loan money was paid out, yyyyMMdd. Joins to dim_date. |
| `customer_sk` | bigint | Surrogate key: xxhash64 of customer_id. **-1 = Unknown customer.** |
| `account_sk` | bigint | Surrogate key: xxhash64 of account_id. **-1 = Unknown account.** |
| `branch_sk` | bigint | Surrogate key: xxhash64 of branch_code. **-1 = Unknown branch.** |
| `loan_type` | string | Home, Personal, Car, Education, Gold or Business Loan. |
| `loan_status` | string | Active, Closed, Pre-Closed, Overdue, Defaulted or Unknown. |
| `loan_amount` | double | Amount of the loan (principal). |
| `outstanding_amount` | double | Amount still owed as reported in the source (also non-zero on closed loans). |
| `interest_rate` | double | Interest rate (%). |
| `emi_amount` | double | Monthly instalment. |
| `tenure_months` | bigint | Loan length in months. |
| `overdue_amount` | double | Overdue amount. Missing became 0. |
| `penalty_amount` | double | Penalty amount. Missing became 0. |

### fact_account_balance

*Fact.* One row per account: its current balance.

| Column | Type | Description |
|---|---|---|
| `account_sk` | bigint | Surrogate key: xxhash64 of account_id. **-1 = Unknown account.** |
| `customer_sk` | bigint | Surrogate key: xxhash64 of customer_id. **-1 = Unknown customer.** |
| `branch_sk` | bigint | Surrogate key: xxhash64 of branch_code. **-1 = Unknown branch.** |
| `current_balance` | double | Current balance. Missing became 0. |
| `available_balance` | double | Available balance. Missing became 0. |
| `has_invalid_balance` | boolean | True when a balance is negative (flagged, not corrected). |

### monthly_transactions

*Mart.* Transactions, failures and amounts per month and channel. Every transaction is counted.

| Column | Type | Description |
|---|---|---|
| `year` | int | Calendar year. |
| `quarter` | int | Quarter (1-4). |
| `month` | int | Month number (1-12). Use it to sort. |
| `month_name` | string | Month abbreviation (Jan, Feb, ...). Use it as a label. |
| `channel` | string | Channel used: ATM, Branch, Mobile App, NEFT, Online Banking, POS, RTGS or UPI. |
| `txn_count` | bigint | Number of transactions. |
| `failed_count` | bigint | Number of failed transactions. |
| `failure_rate_pct` | double | Failed transactions / all transactions x 100. |
| `total_amount` | double | Sum of transaction amounts. |

### monthly_activity

*Mart.* Customers and accounts that sent money each month. Unknown customers and accounts are not counted.

| Column | Type | Description |
|---|---|---|
| `year` | int | Calendar year. |
| `month` | int | Month number (1-12). Use it to sort. |
| `month_name` | string | Month abbreviation (Jan, Feb, ...). Use it as a label. |
| `active_customers` | bigint | Distinct known customers that sent a transaction in the month. |
| `active_accounts` | bigint | Distinct known accounts that sent a transaction in the month. |

### branch_performance

*Mart.* Transactions, failure rate and amount per branch. Transactions with an unknown branch are excluded.

| Column | Type | Description |
|---|---|---|
| `branch_code` | string | Bank's own branch code (business key). |
| `branch_name` | string | Branch name. |
| `branch_type` | string | Branch type. |
| `region` | string | Region of the branch. |
| `city` | string | City. |
| `state` | string | State. |
| `txn_count` | bigint | Number of transactions. |
| `failed_count` | bigint | Number of failed transactions. |
| `failure_rate_pct` | double | Failed transactions / all transactions x 100. |
| `total_amount` | double | Sum of transaction amounts. |

### loan_portfolio

*Mart.* Loans, default rate and amounts per loan type and region.

| Column | Type | Description |
|---|---|---|
| `loan_type` | string | Home, Personal, Car, Education, Gold or Business Loan. |
| `region` | string | Region of the branch. |
| `loan_count` | bigint | Number of loans. |
| `default_rate_pct` | double | Defaulted loans / all loans x 100. |
| `total_loan_amount` | double | Sum of loan amounts. |
| `total_outstanding` | double | Sum of outstanding amounts. |
| `avg_interest_rate` | double | Average interest rate (%). |

### customer_360

*Mart.* One row per customer with accounts, loans and transaction activity.

| Column | Type | Description |
|---|---|---|
| `customer_sk` | bigint | Surrogate key: xxhash64 of customer_id. **-1 = Unknown customer.** |
| `customer_id` | string | Bank's own customer ID (business key). |
| `gender` | string | Male, Female or Unknown (standardised in Silver). |
| `city` | string | City. |
| `state` | string | State. |
| `annual_income` | double | Declared annual income. |
| `kyc_status` | string | Know-your-customer status. Missing values became Pending in Silver. |
| `credit_score` | int | Credit score. Null when missing (not imputed). |
| `risk_category` | string | Risk category as supplied in the source data. |
| `customer_since` | date | Date the customer joined. |
| `is_active` | boolean | Active flag as supplied in the source data. |
| `account_count` | bigint | Number of accounts of the customer. |
| `account_types_held` | bigint | Number of different account types held. |
| `total_balance` | double | Sum of the customer's current balances. |
| `loan_count` | bigint | Number of loans. |
| `loan_outstanding` | double | Sum of outstanding loan amounts. |
| `txn_count` | bigint | Number of transactions. |
| `avg_txn_amount` | double | Average transaction amount. |
| `median_txn_amount` | double | Median transaction amount. |
| `last_txn_date` | date | Date of the customer's latest transaction. |
| `wealth_segment` | string | High (balance >= 1,000,000), Medium (>= 250,000), otherwise Low. Example rule. |
| `activity_segment` | string | Active = a transaction in the last 90 days of the data, otherwise Inactive. Example rule. |

### customer_segments

*Mart.* Customers grouped by state, risk, wealth segment and activity segment.

| Column | Type | Description |
|---|---|---|
| `state` | string | State. |
| `risk_category` | string | Risk category as supplied in the source data. |
| `wealth_segment` | string | High (balance >= 1,000,000), Medium (>= 250,000), otherwise Low. Example rule. |
| `activity_segment` | string | Active = a transaction in the last 90 days of the data, otherwise Inactive. Example rule. |
| `customer_count` | bigint | Number of customers. |
| `avg_credit_score` | double | Average credit score (rounded). |
| `total_balance` | double | Sum of the customer's current balances. |

## Silver layer (`<catalog>.silver`)

One table per source, named `streaming_silver_<entity>`. Silver keeps all source columns and adds the columns below.

| Table | Key | Added or changed by Silver |
|---|---|---|
| `streaming_silver_customers` | customer_id | gender standardised to Male/Female/Unknown; missing email -> `UNKNOWN`; missing kyc_status -> `Pending`; `is_credit_score_missing`; **email, phone, pan_number, aadhar_number replaced by SHA-256 hashes**; `_silver_processed_at` |
| `streaming_silver_accounts` | account_id | missing balances -> 0; missing status -> `Unknown`; `has_invalid_balance` (negative balance); `is_orphaned_customer`; `_silver_processed_at` |
| `streaming_silver_transactions` | transaction_id | missing status -> `Unknown`; missing fee -> 0; missing exchange rate -> 1; `is_orphaned_from_account`; `is_orphaned_to_account` (false when there is no receiving account); `_silver_processed_at` |
| `streaming_silver_loans` | loan_id | missing overdue/penalty -> 0; missing status -> `Unknown`; `is_orphaned_customer`; `is_orphaned_account`; `_silver_processed_at` |
| `streaming_silver_branches` | branch_code | nested JSON flattened to `city`, `state`, `pincode`, `branch_email`, `atm_available`, `branch_manager`, `total_employees`; `has_missing_critical_data`; `_silver_processed_at` |

Columns starting with `_` describe how a row was loaded, not the business data: `_ingest_timestamp` and `_source_file` (Bronze), `_rescued_data` (Bronze, rows with it set are not loaded into Silver), `_silver_processed_at`.

> **PII note:** Silver hashes only email, phone, PAN and Aadhaar. `first_name`, `last_name`, `date_of_birth`, `pincode` (customers) and `ip_address` (transactions) are still stored in clear text in Silver. Gold does not carry them.

## Bronze layer (`<catalog>.bronze`)

`bronze_<source>` holds the raw data plus `_source_file`, `_ingest_timestamp`, `_source_system` and `_rescued_data`. `<source>_quarantine` holds the rows whose `_rescued_data` is not null (rebuilt on every run).
