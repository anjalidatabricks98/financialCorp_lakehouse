# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingest one source with Auto Loader
# MAGIC Reads new files from `/Volumes/<catalog>/bronze/raw/<source>` into `<catalog>.bronze.bronze_<source>`
# MAGIC and refreshes the `<source>_quarantine` table with rows that could not be parsed.
# MAGIC
# MAGIC Parameters: `catalog`, `source` (customers, accounts, transactions, loans or branches).
# MAGIC Format and options per source are in `configs/sources.yml`.
# MAGIC Notebooks are thin starters, and the logic lives in a Python package under src(or lakehouse).

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
dbutils.widgets.text("source", "customers")
catalog = dbutils.widgets.get("catalog")
source = dbutils.widgets.get("source")

# COMMAND ----------

from lakehouse.bronze.ingestion import ingest_source

ingest_source(spark, catalog, source)
