# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality checks
# MAGIC Runs the rules in `configs/quality.yml` (tables not empty, keys unique, share of Unknown keys below a limit).
# MAGIC The notebook **fails** when a rule is broken, so the job fails and sends its failure e-mail.

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from lakehouse.quality.checks import run_all_checks

failures = run_all_checks(spark, catalog)
for message in failures:
    print("FAILED:", message)
assert not failures, f"{len(failures)} data quality check(s) failed"
print("All data quality checks passed.")
