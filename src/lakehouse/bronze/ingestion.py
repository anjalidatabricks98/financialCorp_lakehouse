"""Bronze: raw files -> Delta tables with Auto Loader (minimal transformation)."""
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, lit

from lakehouse.config import MODE_TAG, bronze_settings, bronze_source, bronze_table, volume_path
from lakehouse.bronze.quarantine import write_quarantine_table


def build_autoloader_stream(spark, catalog: str, source: str) -> DataFrame:
    """Build (but do not start) the Auto Loader stream for one source."""
    cfg = bronze_source(source)
    volume = volume_path(catalog)

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cfg["format"])
        .option("cloudFiles.schemaLocation", f"{volume}/_schemas/{source}_{MODE_TAG}")
        .option("cloudFiles.inferColumnTypes", "true")          # real types instead of all-string
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # Auto Loader accepts new columns
        .option("rescuedDataColumn", "_rescued_data")            # unparseable fields land here
    )
    for key, value in cfg["options"].items():
        reader = reader.option(key, value)

    # Audit columns: where each row came from and when it arrived
    return (
        reader.load(f"{volume}/{source}")
        .withColumn("_source_file", col("_metadata.file_path"))
        .withColumn("_ingest_timestamp", current_timestamp())
        .withColumn("_source_system", lit(source))
    )


def write_stream(df: DataFrame, catalog: str, source: str):
    """Start the stream into its Bronze table and return the StreamingQuery."""
    checkpoint = f"{volume_path(catalog)}/_checkpoints/{source}/{source}_{MODE_TAG}"
    return (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")   # the Delta table accepts the new columns Auto Loader found
        .outputMode("append")
        .trigger(**bronze_settings()["trigger"])
        .toTable(bronze_table(catalog, source))
    )


def ingest_source(spark, catalog: str, source: str) -> None:
    """Ingest all new files of one source, then refresh its quarantine table."""
    query = write_stream(build_autoloader_stream(spark, catalog, source), catalog, source)
    query.awaitTermination()   # availableNow stops by itself; this makes Python wait for it
    print(f"Bronze ingestion complete for {source}.")
    write_quarantine_table(spark, catalog, source)
