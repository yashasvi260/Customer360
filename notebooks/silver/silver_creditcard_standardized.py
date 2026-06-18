# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | Credit Card Standardized
# MAGIC
# MAGIC Source tables (bronze_dev.creditcard):
# MAGIC   TODO: list the actual table names once provided
# MAGIC
# MAGIC Output: canonical silver schema, source_system = "creditcard", source_priority = 3
# MAGIC customer_number namespaced as CC_{customer_id}
# MAGIC
# MAGIC ── TODO CHECKLIST ────────────────────────────────────────────────────────
# MAGIC  [ ] Add actual bronze table names under bronze_dev.creditcard
# MAGIC  [ ] Replace every TODO_* placeholder with the actual column name
# MAGIC  [ ] Confirm primary key column for the customer entity
# MAGIC  [ ] Confirm internal join keys between creditcard tables
# MAGIC  [ ] Confirm DOB storage format (Julian / ISO / epoch)
# MAGIC  [ ] Remove this checklist once all TODOs are resolved

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F
from src.silver.canonical_schema import SOURCE_PRIORITY, SOURCE_PREFIX

BRONZE = "bronze_dev"

# COMMAND ----------

@dlt.table(
    name="silver_creditcard_standardized",
    comment="Credit card source customer records standardized to canonical schema. "
            "TODO columns are null until column mapping is confirmed.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def silver_creditcard_standardized():
    # TODO: replace with actual creditcard table name(s)
    # Example: dlt.read(f"{BRONZE}.creditcard.TODO_CUSTOMER_TABLE").alias("cc")
    cc = dlt.read(f"{BRONZE}.creditcard.TODO_CUSTOMER_TABLE").alias("cc")

    return (
        cc
        .select(
            # ── Identity ──────────────────────────────────────────────────────
            F.concat(F.lit(f"{SOURCE_PREFIX['creditcard']}_"), F.col("cc.TODO_CUSTOMER_ID"))
             .alias("customer_number"),
            F.col("cc.TODO_CUSTOMER_ID").cast("string").alias("source_customer_id"),
            F.lit("creditcard").alias("source_system"),
            F.lit(SOURCE_PRIORITY["creditcard"]).alias("source_priority"),

            # ── Name ──────────────────────────────────────────────────────────
            F.col("cc.TODO_FULL_NAME").alias("full_name_raw"),            # TODO
            F.lit(None).cast("string").alias("title"),                    # TODO
            F.col("cc.TODO_FIRST_NAME").alias("first_name"),              # TODO
            F.col("cc.TODO_MIDDLE_NAME").alias("middle_name"),            # TODO
            F.col("cc.TODO_LAST_NAME").alias("last_name"),                # TODO
            F.lit(None).cast("string").alias("last_name_complement"),     # TODO
            F.lit(None).cast("string").alias("mother_maiden_name"),       # TODO

            # ── Tax / Identity ─────────────────────────────────────────────────
            F.col("cc.TODO_SSN").alias("tax_id"),                         # TODO
            F.lit(None).cast("string").alias("tax_id_type"),              # TODO

            # ── Dates ─────────────────────────────────────────────────────────
            F.col("cc.TODO_DOB").cast("date").alias("date_of_birth"),     # TODO
            F.lit(None).cast("date").alias("date_of_death"),              # TODO
            F.col("cc.TODO_OPEN_DATE").cast("date").alias("customer_opening_date"),  # TODO

            # ── Status / Type ──────────────────────────────────────────────────
            F.col("cc.TODO_STATUS").alias("customer_status"),             # TODO
            F.col("cc.TODO_CUST_TYPE").alias("customer_type"),            # TODO
            F.lit(None).cast("string").alias("online_banking_profile_non_customer"),  # TODO

            # ── Address ────────────────────────────────────────────────────────
            F.col("cc.TODO_ADDRESS").alias("address_line_1"),             # TODO
            F.lit(None).cast("string").alias("appt_number"),              # TODO
            F.col("cc.TODO_CITY").alias("city"),                          # TODO
            F.col("cc.TODO_STATE").alias("state_code"),                   # TODO
            F.col("cc.TODO_ZIP").alias("zip_standard"),                   # TODO
            F.lit(None).cast("string").alias("zip_plus4"),                # TODO
            F.lit(None).cast("string").alias("province_code"),            # TODO
            F.lit(None).cast("string").alias("postal_code_intl"),         # TODO
            F.lit(None).cast("string").alias("country_name"),             # TODO
            F.col("cc.TODO_COUNTRY_CODE").alias("country_code_2"),        # TODO
            F.lit(None).cast("string").alias("country_code_3"),           # TODO

            # ── Contact ────────────────────────────────────────────────────────
            F.col("cc.TODO_PHONE_MOBILE").alias("phone_mobile"),          # TODO
            F.col("cc.TODO_PHONE_HOME").alias("phone_home"),              # TODO
            F.lit(None).cast("string").alias("phone_business"),           # TODO
            F.col("cc.TODO_EMAIL").alias("email"),                        # TODO

            # ── Internal ───────────────────────────────────────────────────────
            F.lit(None).cast("string").alias("employee_code"),            # TODO
            F.col("cc.TODO_BRANCH").alias("primary_branch"),              # TODO
            F.col("cc.TODO_OFFICER").alias("primary_officer"),            # TODO
            F.lit(None).cast("string").alias("commercial_officer"),       # TODO
            F.lit(None).cast("string").alias("customer_acquired_bank_code"),  # TODO
            F.col("cc.TODO_INDUSTRY").alias("industry_code_naics"),       # TODO
            F.lit(None).cast("string").alias("legal_entity"),             # TODO
            F.col("cc.TODO_LOB").alias("line_of_business"),               # TODO

            F.current_timestamp().alias("_standardized_at"),
        )
        .filter(F.col("source_customer_id").isNotNull())
        .dropDuplicates(["customer_number"])
    )
