# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | Customer Unified
# MAGIC
# MAGIC UNION ALL of all 4 source-standardized tables.
# MAGIC One row per source customer record — NOT one row per person.
# MAGIC Entity resolution (matching) runs downstream on this table.
# MAGIC
# MAGIC | source_priority | source_system | authoritative for |
# MAGIC |-----------------|---------------|-------------------|
# MAGIC | 1               | signature     | identity, tax_id, DOB, name |
# MAGIC | 2               | lpl           | investment account fields |
# MAGIC | 3               | creditcard    | card-side contact/address |
# MAGIC | 4               | trust         | trust/fiduciary fields |

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F
from src.silver.canonical_schema import CANONICAL_FIELDS

# COMMAND ----------

@dlt.table(
    name="silver_customer_unified",
    comment="All source customer records in a single canonical schema. "
            "One row per source record. Downstream matching links records across sources.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def silver_customer_unified():
    sig  = dlt.read("silver_signature_standardized")
    lpl  = dlt.read("silver_lpl_standardized")
    cc   = dlt.read("silver_creditcard_standardized")
    trust = dlt.read("silver_trust_standardized")

    return (
        sig
        .unionByName(lpl)
        .unionByName(cc)
        .unionByName(trust)
        .select(*CANONICAL_FIELDS)   # enforce column order & completeness
    )
