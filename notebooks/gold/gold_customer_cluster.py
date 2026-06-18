# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | Customer Cluster (gold_customer_cluster)
# MAGIC
# MAGIC Connected components via iterative label propagation — no GraphFrames needed.
# MAGIC Each customer inherits the minimum customer_number in its connected component.
# MAGIC
# MAGIC Algorithm:
# MAGIC   1. Init: cluster_id = customer_number for every node
# MAGIC   2. Iterate: for each edge (l, r), cluster_id[node] = min(cluster_id of all neighbors)
# MAGIC   3. Stop when no cluster_id changes (convergence)
# MAGIC   Max iterations capped at 20 (handles components up to ~2^20 hops deep)

# COMMAND ----------

import dlt
from pyspark.sql import functions as F, SparkSession

# COMMAND ----------

MAX_ITER = 20

@dlt.table(
    name="gold_customer_cluster",
    comment="Cluster assignment for every customer — cluster_id is the min customer_number in component",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_customer_cluster():
    spark: SparkSession = SparkSession.getActiveSession()

    edges = dlt.read("gold_match_joint").select(
        F.col("customer_number_l").alias("src"),
        F.col("customer_number_r").alias("dst"),
    )

    # All unique nodes
    nodes = (
        edges.select(F.col("src").alias("id"))
        .union(edges.select(F.col("dst").alias("id")))
        .distinct()
        .withColumn("cluster_id", F.col("id"))
    )

    # Undirected edge list (both directions)
    all_edges = edges.union(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst")))

    prev_count = -1
    for _ in range(MAX_ITER):
        # Propagate: for each node, take the min cluster_id from all neighbors
        propagated = (
            all_edges
            .join(nodes.withColumnRenamed("cluster_id", "neighbor_cluster"),
                  all_edges.dst == nodes.id)
            .groupBy("src")
            .agg(F.min("neighbor_cluster").alias("min_neighbor_cluster"))
        )

        nodes = (
            nodes
            .join(propagated, nodes.id == propagated.src, "left")
            .withColumn(
                "cluster_id",
                F.least(F.col("cluster_id"), F.coalesce(F.col("min_neighbor_cluster"), F.col("cluster_id")))
            )
            .drop("src", "min_neighbor_cluster")
        )
        # Convergence check — stop when no node changed cluster_id
        changed = nodes.filter(F.col("cluster_id") != F.col("id")).count()
        if changed == 0:
            break
        prev_count = changed

    return (
        nodes
        .withColumnRenamed("id", "customer_number")
        .withColumn("_clustered_at", F.current_timestamp())
    )
