# Databricks notebook source
# MAGIC %md
# MAGIC # Delta maintenance (run on its own schedule, for example weekly)
# MAGIC - **OPTIMIZE** merges many small files into fewer large ones.
# MAGIC - **ZORDER** keeps related values close together, so filtered queries read less data.
# MAGIC - **VACUUM** deletes old unused files (keeps the retention period set in `configs/maintenance.yml`).
# MAGIC
# MAGIC Run it when no load is running. Tables and ZORDER columns: `configs/maintenance.yml`.

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from lakehouse.maintenance import run_maintenance

run_maintenance(spark, catalog)
