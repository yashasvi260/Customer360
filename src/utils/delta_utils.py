from pyspark.sql import DataFrame, SparkSession
from delta.tables import DeltaTable


def upsert_delta(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    merge_keys: list[str],
) -> None:
    """Merge-upsert a DataFrame into a Delta table."""
    if not DeltaTable.isDeltaTable(spark, target_path):
        df.write.format("delta").mode("overwrite").save(target_path)
        return

    target = DeltaTable.forPath(spark, target_path)
    condition = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)

    (
        target.alias("target")
        .merge(df.alias("source"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def overwrite_delta(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def append_delta(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("append").save(path)


def optimize_and_vacuum(spark: SparkSession, path: str, retain_hours: int = 168) -> None:
    spark.sql(f"OPTIMIZE delta.`{path}`")
    spark.sql(f"VACUUM delta.`{path}` RETAIN {retain_hours} HOURS")
