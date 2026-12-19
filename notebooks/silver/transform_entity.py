# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: clean one entity
# MAGIC Reads `<catalog>.bronze.bronze_<entity>` as a stream and, for every micro-batch:
# MAGIC drops rescued (malformed) rows, removes duplicates, applies the entity's cleaning rules
# MAGIC (see `src/lakehouse/silver/<entity>.py`), flags orphaned references and MERGEs into
# MAGIC `<catalog>.silver.streaming_silver_<entity>`.
# MAGIC
# MAGIC Parameters: `catalog`, `entity` (customers, accounts, transactions, loans or branches).
# MAGIC
# MAGIC Run order matters for referential flags: customers -> accounts -> transactions and loans.
# MAGIC The job in `resources/jobs/pipeline.yml` takes care of it.
# MAGIC
# MAGIC **Why not Auto Loader here?** Auto Loader discovers new *files*. A Bronze table is already Delta,
# MAGIC so `readStream.table()` follows its transaction log instead.

# COMMAND ----------

import os, sys

# Make the `lakehouse` package in ../../src importable (works for interactive runs and bundle jobs)
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src")))

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
dbutils.widgets.text("entity", "customers")
catalog = dbutils.widgets.get("catalog")
entity = dbutils.widgets.get("entity")

# COMMAND ----------

from lakehouse.silver.runner import run_silver

run_silver(spark, catalog, entity)
