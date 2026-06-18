# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | Customer Transformation
# MAGIC Cleanses and standardizes raw customer records from bronze.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from src.transformation.base_transformer import BaseTransformer
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("source_path", "", "Bronze Source Path")
dbutils.widgets.text("target_path", "", "Silver Target Path")

source_path = dbutils.widgets.get("source_path")
target_path = dbutils.widgets.get("target_path")

# COMMAND ----------

class CustomerTransformer(BaseTransformer):
    def transform(self, df: DataFrame) -> DataFrame:
        return (
            df
            .filter(F.col("customer_id").isNotNull())
            .withColumn("email", F.lower(F.trim(F.col("email"))))
            .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
            .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
            .withColumn("full_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
            .withColumn("created_date", F.to_date(F.col("created_date")))
            .withColumn("_updated_at", F.current_timestamp())
            .dropDuplicates(["customer_id"])
            .drop("_ingested_at", "_source")
        )

transformer = CustomerTransformer(
    spark,
    table_name="customers",
    source_path=source_path,
    target_path=target_path,
    merge_keys=["customer_id"],
)
transformer.run()
