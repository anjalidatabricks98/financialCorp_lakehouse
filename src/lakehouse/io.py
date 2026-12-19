from pyspark.sql import DataFrame

from lakehouse.config import gold_table


def write_gold_table(df: DataFrame, catalog: str, name: str) -> None:
    """Gold tables are rebuilt from scratch on every run (overwrite).
    overwriteSchema lets the table take new or removed columns when the code changes."""
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(gold_table(catalog, name)))
    print(f"written: {gold_table(catalog, name)}")
