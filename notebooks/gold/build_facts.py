# Databricks notebook source
# MAGIC %md
# MAGIC # Gold facts
# MAGIC What happened. Rows and numbers come from Silver; the dimensions only supply the keys.
# MAGIC Run `build_dimensions` first.
# MAGIC
# MAGIC | Fact | Grain |
# MAGIC |---|---|
# MAGIC | `fact_transaction` | one row per transaction (customer and branch are those of the sending account) |
# MAGIC | `fact_loan` | one row per loan |
# MAGIC | `fact_account_balance` | one row per account (current balance) |
# MAGIC
# MAGIC `fillna(-1, [...])` turns keys that were not found by the left joins into the Unknown member:
# MAGIC
# MAGIC | transaction_id | customer_sk (before) | customer_sk (after) |
# MAGIC |---|---|---|
# MAGIC | T1 | 8812 | 8812 |
# MAGIC | T2 | null | -1 |

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from lakehouse.gold.facts import build_facts

build_facts(spark, catalog)
