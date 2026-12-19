"""Data quality checks driven by configs/quality.yml. Returns a list of failure messages."""
from pyspark.sql import functions as F

from lakehouse.config import load_yaml


def _full(catalog: str, table: str) -> str:
    return f"{catalog}.{table}"


def check_not_empty(spark, catalog: str, tables: list) -> list:
    return [f"{t} is empty" for t in tables if spark.table(_full(catalog, t)).isEmpty()]


def check_unique_keys(spark, catalog: str, rules: dict) -> list:
    failures = []
    for table, keys in rules.items():
        duplicates = (spark.table(_full(catalog, table)).groupBy(*keys).count()
                      .where("count > 1").count())
        if duplicates:
            failures.append(f"{table}: {duplicates} duplicate values of {keys}")
    return failures


def check_unknown_keys(spark, catalog: str, rules: dict) -> list:
    failures = []
    for table, columns in rules.items():
        df = spark.table(_full(catalog, table))
        total = df.count()
        for column, max_pct in columns.items():
            unknown = df.where(F.col(column) == -1).count()
            pct = round(100 * unknown / total, 2) if total else 0.0
            if pct > max_pct:
                failures.append(f"{table}.{column}: {pct}% unknown (limit {max_pct}%)")
    return failures


def run_all_checks(spark, catalog: str) -> list:
    rules = load_yaml("quality.yml")
    return (check_not_empty(spark, catalog, rules["not_empty"])
            + check_unique_keys(spark, catalog, rules["unique_keys"])
            + check_unknown_keys(spark, catalog, rules["max_unknown_key_pct"]))
