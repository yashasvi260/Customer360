# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | DQ Validation Metrics (gold_dq_validation_metrics)
# MAGIC
# MAGIC Tracks: completeness per field, match rate, cluster size distribution,
# MAGIC singleton rate, and anomaly flags.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

# COMMAND ----------

MONITORED_FIELDS = [
    "tax_id", "date_of_birth", "email", "phone_mobile",
    "address_line_1", "first_name", "last_name",
]

@dlt.table(
    name="gold_dq_validation_metrics",
    comment="Data quality metrics for the Customer360 pipeline",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_dq_validation_metrics():
    unified  = dlt.read("silver_customer_unified")
    clusters = dlt.read("gold_customer_cluster")
    golden   = dlt.read("gold_customer_golden_record")

    spark = SparkSession.getActiveSession()
    run_ts = F.current_timestamp()

    total_customers   = unified.count()
    total_clusters    = clusters.select("cluster_id").distinct().count()
    total_golden      = golden.count()

    # Cluster size distribution
    cluster_sizes = (
        clusters
        .groupBy("cluster_id")
        .agg(F.count("customer_number").alias("cluster_size"))
    )
    singleton_count = cluster_sizes.filter(F.col("cluster_size") == 1).count()
    multi_count     = cluster_sizes.filter(F.col("cluster_size") > 1).count()

    # Completeness per field on golden records
    completeness_rows = []
    for field in MONITORED_FIELDS:
        filled = golden.filter(
            F.col(field).isNotNull() & (F.col(field) != "")
        ).count()
        completeness_rows.append((
            field,
            round(filled / total_golden, 4) if total_golden else 0.0,
            filled,
            total_golden,
        ))

    completeness_df = spark.createDataFrame(
        completeness_rows,
        schema="field_name string, completeness_rate double, filled_count long, total_count long",
    ).withColumn("metric_type", F.lit("completeness"))

    # Summary metrics row
    summary_df = spark.createDataFrame(
        [
            ("total_input_customers",  float(total_customers),  total_customers,  total_customers),
            ("total_clusters",         float(total_clusters),   total_clusters,   total_customers),
            ("singleton_clusters",     float(singleton_count),  singleton_count,  total_clusters),
            ("multi_member_clusters",  float(multi_count),      multi_count,      total_clusters),
            ("match_rate",
             round((total_customers - singleton_count) / total_customers, 4) if total_customers else 0.0,
             total_customers - singleton_count,
             total_customers),
        ],
        schema="field_name string, completeness_rate double, filled_count long, total_count long",
    ).withColumn("metric_type", F.lit("pipeline_summary"))

    return (
        completeness_df
        .union(summary_df)
        .withColumn("_evaluated_at", run_ts)
    )
