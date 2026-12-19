# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Unity Catalog setup (run once per environment)
# MAGIC Creates the catalog, the `bronze`, `silver` and `gold` schemas, and two Volumes:
# MAGIC - `<catalog>.bronze.raw`: landing zone for the 5 source files
# MAGIC - `<catalog>.silver.checkpoints`: streaming checkpoints for the Silver layer
# MAGIC
# MAGIC Needs the `CREATE CATALOG` privilege. If you do not have it, ask an admin or point `catalog` at one you own.
# MAGIC After running it, upload the data files (see the last cell), then run the `lakehouse_pipeline` job.

# COMMAND ----------

dbutils.widgets.text("catalog", "practice_project")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

schema_comments = {
    "bronze": "Raw ingested data: minimal transformation, schema-on-read, quarantine tables",
    "silver": "Cleansed, deduplicated, PII-masked, referentially-flagged data",
    "gold": "Star schema (dimensions and facts) and KPI marts for dashboards",
}
sources = ["customers", "accounts", "transactions", "loans", "branches"]

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'FinanceCorp Bank digital banking lakehouse'")
for schema, comment in schema_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")
    print(f"schema ready: {catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.raw COMMENT 'Landing zone for raw source files'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.silver.checkpoints COMMENT 'Checkpoints for Silver streaming jobs'")

volume_path = f"/Volumes/{catalog}/bronze/raw"
for source in sources:
    dbutils.fs.mkdirs(f"{volume_path}/{source}")
    print(f"folder ready: {volume_path}/{source}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upload the data files
# MAGIC Catalog Explorer -> `<catalog>` -> `bronze` -> Volumes -> `raw` -> open the folder -> **Upload to this volume**.
# MAGIC
# MAGIC | File | Target folder |
# MAGIC |---|---|
# MAGIC | customers.csv | `raw/customers/` |
# MAGIC | accounts.json | `raw/accounts/` |
# MAGIC | transactions.csv | `raw/transactions/` |
# MAGIC | loans.jsonl | `raw/loans/` |
# MAGIC | branches.json | `raw/branches/` |
