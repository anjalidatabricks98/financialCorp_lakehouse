import pytest
from pyspark.sql import SparkSession

CATALOG = "spark_catalog"   # the local session catalog; on Databricks this is your Unity Catalog catalog


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[1]")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    for schema in ("silver", "gold"):
        session.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def catalog():
    return CATALOG
