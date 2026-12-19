# Databricks notebook source
# MAGIC %md
# MAGIC # Gold marts
# MAGIC Ready-made summary tables for the dashboards. Each one joins a **fact** to the **dimensions** it needs,
# MAGIC then aggregates. Run `build_facts` first. Logic: `src/lakehouse/gold/marts.py`.
# MAGIC
# MAGIC | Mart | Built from | Question it answers |
# MAGIC |---|---|---|
# MAGIC | `monthly_transactions` | fact_transaction + dim_date | How many transactions per month and channel, and how many failed? |
# MAGIC | `monthly_activity` | fact_transaction + dim_date | How many customers and accounts sent money each month? |
# MAGIC | `branch_performance` | fact_transaction + dim_branch | Volume and failure rate per branch |
# MAGIC | `loan_portfolio` | fact_loan + dim_branch | Default rate and amounts per loan type and region |
# MAGIC | `customer_360` | dim_customer + dim_account + all facts | One row per customer with everything known about them |
# MAGIC | `customer_segments` | customer_360 | Customers by state, risk, wealth and activity |
# MAGIC
# MAGIC ### Rules to remember
# MAGIC - **"Active"** (monthly_activity) = the account sent at least one transaction that month. Transactions with an
# MAGIC   unknown account or customer (-1) are not counted. It does not check that the account is still open.
# MAGIC - **branch_performance** leaves out transactions whose branch is unknown: they cannot be assigned to a branch.
# MAGIC - **monthly_transactions** keeps every transaction, because money moved whoever owns the account.
# MAGIC - **customer_360**: the wealth limits (1,000,000 / 250,000) and the 90-day activity rule are example rules,
# MAGIC   not business-approved ones. "Active" is measured against the latest date in the data, not today.
# MAGIC
# MAGIC ### Equivalent SQL for monthly_transactions
# MAGIC ```sql
# MAGIC SELECT d.year, d.quarter, d.month, d.month_name, t.channel,
# MAGIC        COUNT(*) AS txn_count,
# MAGIC        SUM(CASE WHEN t.status = 'Failed' THEN 1 ELSE 0 END) AS failed_count,
# MAGIC        ROUND(AVG(CASE WHEN t.status = 'Failed' THEN 1.0 ELSE 0.0 END) * 100, 2) AS failure_rate_pct,
# MAGIC        SUM(t.amount) AS total_amount
# MAGIC FROM gold.fact_transaction AS t
# MAGIC INNER JOIN gold.dim_date AS d ON t.date_key = d.date_key
# MAGIC GROUP BY d.year, d.quarter, d.month, d.month_name, t.channel;
# MAGIC ```

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from lakehouse.gold.marts import build_marts

build_marts(spark, catalog)
