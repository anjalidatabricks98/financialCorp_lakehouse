"""Silver: read a Bronze table as a stream, clean each micro-batch, MERGE into Silver.

foreachBatch hands every micro-batch over as a normal DataFrame, so window functions and joins work,
and MERGE (upsert) can replace a blind overwrite.
"""
from pyspark.sql import functions as F

from lakehouse.config import bronze_table, silver_checkpoint, silver_entity, silver_table
from lakehouse.silver import accounts, branches, customers, loans, transactions
from lakehouse.silver.helpers import dedup_exact, upsert_to_delta

TRANSFORMS = {
    "customers": customers.transform,
    "accounts": accounts.transform,
    "transactions": transactions.transform,
    "loans": loans.transform,
    "branches": branches.transform,
}


def make_batch_processor(spark, catalog: str, entity: str):
    """Return the function that foreachBatch calls for every micro-batch of `entity`."""
    spec = silver_entity(entity)
    transform = TRANSFORMS[entity]

    def process_batch(micro_batch_df, batch_id: int):
        df = micro_batch_df.where(F.col("_rescued_data").isNull())   # bad rows stay in Bronze quarantine
        if df.isEmpty():
            return
        df = dedup_exact(df, [spec["pk"]], order_by_col=spec["order_by"])

        # Tables used for the referential-integrity flags, read fresh for every batch
        references = [spark.table(silver_table(catalog, r["entity"])).select(r["key"])
                      for r in spec["references"]]

        df = transform(df, *references).withColumn("_silver_processed_at", F.current_timestamp())
        upsert_to_delta(spark, df, silver_table(catalog, entity), merge_keys=[spec["pk"]])

    return process_batch


def run_silver(spark, catalog: str, entity: str) -> None:
    """Process everything new in the Bronze table of `entity`, then stop (availableNow)."""
    query = (
        spark.readStream.table(bronze_table(catalog, entity))
        .writeStream
        .foreachBatch(make_batch_processor(spark, catalog, entity))
        .option("checkpointLocation", silver_checkpoint(catalog, entity))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    print(f"Silver run complete for {entity}.")
