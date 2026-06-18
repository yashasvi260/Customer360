# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | Golden Record (gold_customer_golden_record)
# MAGIC
# MAGIC One row per cluster. Field sourcing priority:
# MAGIC
# MAGIC   1. source_priority (signature=1 > lpl=2 > creditcard=3 > trust=4)
# MAGIC   2. has_tax_id desc  — record with SSN preferred within same source
# MAGIC   3. completeness_score desc — most complete record within same source+tax_id tier
# MAGIC   4. customer_opening_date desc — most recent as tiebreaker
# MAGIC
# MAGIC The PRIMARY record (rank=1) provides the base values.
# MAGIC For each field that is null on the primary, we coalesce from the next-ranked
# MAGIC record that has a non-null value, respecting the same source priority order.

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.silver.canonical_schema import MERGE_FIELDS

# COMMAND ----------

@dlt.table(
    name="gold_customer_golden_record",
    comment="One merged golden record per customer cluster. "
            "Fields sourced by: signature > lpl > creditcard > trust, "
            "then completeness, then recency.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_customer_golden_record():
    unified  = dlt.read("silver_customer_unified")
    clusters = dlt.read("gold_customer_cluster")

    enriched = unified.join(
        clusters.select("customer_number", "cluster_id"),
        on="customer_number",
        how="inner",
    )

    # ── Step 1: rank every record within its cluster ──────────────────────────
    completeness_score = sum(
        F.when(F.col(f).isNotNull() & (F.col(f).cast("string") != ""), F.lit(1))
         .otherwise(F.lit(0))
        for f in MERGE_FIELDS
    )

    ranked = (
        enriched
        .withColumn("completeness_score", completeness_score)
        .withColumn("has_tax_id",
            F.when(F.col("tax_id").isNotNull() & (F.col("tax_id") != ""), F.lit(1))
             .otherwise(F.lit(0))
        )
        .withColumn(
            "row_rank",
            F.row_number().over(
                Window.partitionBy("cluster_id")
                .orderBy(
                    F.col("source_priority").asc(),          # signature wins
                    F.col("has_tax_id").desc(),              # SSN present preferred
                    F.col("completeness_score").desc(),      # most complete next
                    F.col("customer_opening_date").desc_nulls_last(),  # most recent last
                )
            )
        )
    )

    primary = ranked.filter(F.col("row_rank") == 1)

    # ── Step 2: best non-null value per field, respecting source priority ─────
    # Window ordered by source_priority so signature value is picked first
    # when multiple cluster members have a non-null value for the same field.
    # rowsBetween unbounded: every row in the cluster sees ALL members so
    # first(field, ignorenulls=True) picks the first non-null in priority order
    priority_window = (
        Window.partitionBy("cluster_id")
        .orderBy(
            F.col("source_priority").asc(),
            F.col("has_tax_id").desc(),
            F.col("completeness_score").desc(),
            F.col("customer_opening_date").desc_nulls_last(),
        )
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    )

    filled = enriched.withColumn("completeness_score", completeness_score) \
                     .withColumn("has_tax_id",
                         F.when(F.col("tax_id").isNotNull() & (F.col("tax_id") != ""), F.lit(1))
                          .otherwise(F.lit(0))
                     )

    for field in MERGE_FIELDS:
        filled = filled.withColumn(
            f"_best_{field}",
            F.first(F.col(field), ignorenulls=True).over(priority_window)
        )

    best_values = (
        filled
        .select("cluster_id", *[F.col(f"_best_{f}").alias(f"best_{f}") for f in MERGE_FIELDS])
        .dropDuplicates(["cluster_id"])
    )

    # ── Step 3: primary record base + fill nulls with source-priority best ────
    return (
        primary
        .join(best_values, on="cluster_id", how="left")
        .select(
            F.col("cluster_id").alias("golden_customer_id"),
            F.col("source_system").alias("primary_source_system"),
            F.col("source_priority").alias("primary_source_priority"),

            # Each field: primary value, fall back to source-priority best
            *[
                F.coalesce(F.col(f), F.col(f"best_{f}")).alias(f)
                for f in MERGE_FIELDS
            ],

            F.col("cluster_id"),
            F.current_timestamp().alias("_golden_at"),
        )
    )
