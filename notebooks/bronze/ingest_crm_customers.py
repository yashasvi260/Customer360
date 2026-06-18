# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze | CRM Customers Ingestion
# MAGIC Ingests raw customer records from the CRM source into the bronze Delta layer.

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from src.ingestion.base_ingestor import BaseIngestor
from pyspark.sql import DataFrame

# COMMAND ----------

dbutils.widgets.text("source_path", "", "Source Path")
dbutils.widgets.text("target_path", "", "Target Path")

source_path = dbutils.widgets.get("source_path")
target_path = dbutils.widgets.get("target_path")

# COMMAND ----------

class CrmCustomerIngestor(BaseIngestor):
    def read(self) -> DataFrame:
        return (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(self.source_path)
        )

ingestor = CrmCustomerIngestor(spark, source_name="crm_customers", target_path=target_path)
ingestor.run()
