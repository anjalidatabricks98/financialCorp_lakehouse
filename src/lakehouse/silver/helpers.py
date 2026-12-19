"""Generic Silver building blocks: PII hashing, dedup, orphan flags and MERGE upsert."""
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window


def hash_pii(df: DataFrame, columns: list) -> DataFrame:
    """Replace PII columns with SHA-256 hashes. Nulls stay null (sha2 of null is null)."""
    for c in columns:
        df = df.withColumn(c, F.sha2(F.col(c).cast(StringType()), 256))
    return df


def dedup_exact(df: DataFrame, pk_cols: list, order_by_col: Optional[str] = None) -> DataFrame:
    """Keep one row per key inside a micro-batch (the latest by `order_by_col`).
    Duplicates across batches are handled by the MERGE in `upsert_to_delta`."""
    if order_by_col is not None:
        if order_by_col not in df.columns:
            raise ValueError(f"Order-by column not found: {order_by_col}")
        window = Window.partitionBy(*pk_cols).orderBy(F.col(order_by_col).desc())
    else:
        window = Window.partitionBy(*pk_cols).orderBy(F.lit(1))   # arbitrary row is kept
    return df.withColumn("_rn", F.row_number().over(window)).where(F.col("_rn") == 1).drop("_rn")


def flag_orphans(df: DataFrame, valid_ids: DataFrame, key: str, flag_col: str,
                 allow_null: bool = False) -> DataFrame:
    """Add a boolean `flag_col` that is true when df[key] has no match in valid_ids[key].
    Rows are flagged, never dropped. With allow_null=True an empty key is not an orphan."""
    lookup = (valid_ids.select(F.col(key).alias("_valid_key")).dropDuplicates()
              .withColumn("_matched", F.lit(True)))
    joined = df.join(lookup, df[key] == lookup["_valid_key"], "left")
    is_orphan = F.col("_matched").isNull()
    if allow_null:
        is_orphan = F.col(key).isNotNull() & is_orphan
    return joined.withColumn(flag_col, is_orphan).drop("_matched", "_valid_key")


def upsert_to_delta(spark: SparkSession, micro_batch_df: DataFrame, target_table: str,
                    merge_keys: list) -> None:
    """MERGE: matched rows are updated, new rows inserted. Creates the table on the first run."""
    from delta.tables import DeltaTable   # imported here so unit tests run without delta-spark

    if not merge_keys:
        raise ValueError("At least one merge key is required.")

    if not spark.catalog.tableExists(target_table):
        micro_batch_df.write.format("delta").mode("append").saveAsTable(target_table)
        return

    condition = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
    (
        DeltaTable.forName(spark, target_table).alias("t")
        .merge(micro_batch_df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
