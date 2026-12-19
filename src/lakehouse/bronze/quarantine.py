from pyspark.sql.functions import col

from lakehouse.config import bronze_table, quarantine_table


def write_quarantine_table(spark, catalog: str, source: str) -> None:
    """Rows with unparseable fields (_rescued_data is not null) are copied to a quarantine table.
    The table is rebuilt on every run, so it always shows the current set of bad rows."""
    bad_rows = spark.table(bronze_table(catalog, source)).where(col("_rescued_data").isNotNull())
    target = quarantine_table(catalog, source)
    bad_rows.write.format("delta").mode("overwrite").saveAsTable(target)
    print(f"Quarantine table refreshed: {target} | bad records: {bad_rows.count()}")
