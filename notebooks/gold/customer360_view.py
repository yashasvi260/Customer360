# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | Customer360 Unified View
# MAGIC Aggregates customer profile with transaction history into the Customer360 gold table.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from src.utils.delta_utils import upsert_delta
from src.utils.logger import get_logger, log_pipeline_start, log_pipeline_end
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("silver_customers_path", "", "Silver Customers Path")
dbutils.widgets.text("silver_transactions_path", "", "Silver Transactions Path")
dbutils.widgets.text("target_path", "", "Gold Target Path")

silver_customers_path    = dbutils.widgets.get("silver_customers_path")
silver_transactions_path = dbutils.widgets.get("silver_transactions_path")
target_path              = dbutils.widgets.get("target_path")

logger = get_logger("gold.customer360")

# COMMAND ----------

log_pipeline_start(logger, "gold", "customer360")

customers    = spark.read.format("delta").load(silver_customers_path)
transactions = spark.read.format("delta").load(silver_transactions_path)

txn_agg = (
    transactions
    .groupBy("customer_id")
    .agg(
        F.count("transaction_id").alias("total_transactions"),
        F.sum("amount").alias("total_spend"),
        F.max("transaction_date").alias("last_transaction_dt"),
    )
)

customer360 = (
    customers
    .join(txn_agg, on="customer_id", how="left")
    .withColumn("lifetime_days", F.datediff(F.current_date(), F.col("created_date")))
    .withColumn("_refreshed_at", F.current_timestamp())
    .select(
        "customer_id", "full_name", "email",
        "total_transactions", "total_spend", "last_transaction_dt",
        "lifetime_days", "_refreshed_at",
    )
)

upsert_delta(spark, customer360, target_path, merge_keys=["customer_id"])
log_pipeline_end(logger, "gold", "customer360", customer360.count())
