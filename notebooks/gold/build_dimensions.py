# Databricks notebook source
# MAGIC %md
# MAGIC # Gold dimensions
# MAGIC Who, where and when: `dim_customer`, `dim_account`, `dim_branch`, `dim_date`.
# MAGIC `_sk` = surrogate key. The row with key **-1** means "Unknown".
# MAGIC
# MAGIC ### Why a surrogate key?
# MAGIC In this dataset the business key (for example `account_id`) would also work. Surrogate keys are the
# MAGIC star-schema convention and they make it possible to add history (SCD2) later, because then one
# MAGIC `account_id` has several rows and a fact must point to one specific version.
# MAGIC They also allow an Unknown member (-1) and keep the model independent of the source system's ID format.
# MAGIC
# MAGIC ### The Unknown row
# MAGIC `unionByName(..., allowMissingColumns=True)` appends a row that has only the key (-1) and nulls elsewhere.
# MAGIC Any fact whose customer/account/branch cannot be found gets -1 and still matches a row when joined.
# MAGIC
# MAGIC | customer_sk | customer_id | city |
# MAGIC |---|---|---|
# MAGIC | (long number) | CUST_000001 | Delhi |
# MAGIC | -1 | null | null |
# MAGIC
# MAGIC `dim_customer` holds no names or contact details (PII stays out of Gold).

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from lakehouse.gold.dimensions import build_dimensions

build_dimensions(spark, catalog)
