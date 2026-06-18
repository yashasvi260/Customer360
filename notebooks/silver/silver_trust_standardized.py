# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | Trust Standardized
# MAGIC
# MAGIC Source tables (bronze_dev.trust):
# MAGIC   edwtrustfis — trust & fiduciary customer records
# MAGIC
# MAGIC Output: canonical silver schema, source_system = "trust", source_priority = 4
# MAGIC customer_number namespaced as TRU_{customer_id}
# MAGIC
# MAGIC ── TODO CHECKLIST ────────────────────────────────────────────────────────
# MAGIC  [ ] Replace every TODO_* placeholder with the actual EDWTRUSTFIS column name
# MAGIC  [ ] Confirm primary key column for customer identity
# MAGIC  [ ] Confirm DOB storage format (Julian / ISO / epoch)
# MAGIC  [ ] Confirm if additional trust tables need to be joined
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
    name="silver_trust_standardized",
    comment="Trust source customer records standardized to canonical schema. "
            "TODO columns are null until column mapping is confirmed.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def silver_trust_standardized():
    trust = dlt.read(f"{BRONZE}.trust.edwtrustfis").alias("tr")

    return (
        trust
        .select(
            # ── Identity ──────────────────────────────────────────────────────
            F.concat(F.lit(f"{SOURCE_PREFIX['trust']}_"), F.col("tr.TODO_CUSTOMER_ID"))
             .alias("customer_number"),
            F.col("tr.TODO_CUSTOMER_ID").cast("string").alias("source_customer_id"),
            F.lit("trust").alias("source_system"),
            F.lit(SOURCE_PRIORITY["trust"]).alias("source_priority"),

            # ── Name ──────────────────────────────────────────────────────────
            F.col("tr.TODO_FULL_NAME").alias("full_name_raw"),            # TODO
            F.lit(None).cast("string").alias("title"),                    # TODO
            F.col("tr.TODO_FIRST_NAME").alias("first_name"),              # TODO
            F.col("tr.TODO_MIDDLE_NAME").alias("middle_name"),            # TODO
            F.col("tr.TODO_LAST_NAME").alias("last_name"),                # TODO
            F.lit(None).cast("string").alias("last_name_complement"),     # TODO
            F.lit(None).cast("string").alias("mother_maiden_name"),       # TODO

            # ── Tax / Identity ─────────────────────────────────────────────────
            F.col("tr.TODO_SSN").alias("tax_id"),                         # TODO
            F.lit(None).cast("string").alias("tax_id_type"),              # TODO

            # ── Dates ─────────────────────────────────────────────────────────
            F.col("tr.TODO_DOB").cast("date").alias("date_of_birth"),     # TODO
            F.lit(None).cast("date").alias("date_of_death"),              # TODO
            F.col("tr.TODO_OPEN_DATE").cast("date").alias("customer_opening_date"),  # TODO

            # ── Status / Type ──────────────────────────────────────────────────
            F.col("tr.TODO_STATUS").alias("customer_status"),             # TODO
            F.lit(None).cast("string").alias("customer_type"),            # TODO
            F.lit(None).cast("string").alias("online_banking_profile_non_customer"),  # TODO

            # ── Address ────────────────────────────────────────────────────────
            F.col("tr.TODO_ADDRESS").alias("address_line_1"),             # TODO
            F.lit(None).cast("string").alias("appt_number"),              # TODO
            F.col("tr.TODO_CITY").alias("city"),                          # TODO
            F.col("tr.TODO_STATE").alias("state_code"),                   # TODO
            F.col("tr.TODO_ZIP").alias("zip_standard"),                   # TODO
            F.lit(None).cast("string").alias("zip_plus4"),                # TODO
            F.lit(None).cast("string").alias("province_code"),            # TODO
            F.lit(None).cast("string").alias("postal_code_intl"),         # TODO
            F.lit(None).cast("string").alias("country_name"),             # TODO
            F.col("tr.TODO_COUNTRY_CODE").alias("country_code_2"),        # TODO
            F.lit(None).cast("string").alias("country_code_3"),           # TODO

            # ── Contact ────────────────────────────────────────────────────────
            F.col("tr.TODO_PHONE_MOBILE").alias("phone_mobile"),          # TODO
            F.col("tr.TODO_PHONE_HOME").alias("phone_home"),              # TODO
            F.col("tr.TODO_PHONE_BUS").alias("phone_business"),           # TODO
            F.col("tr.TODO_EMAIL").alias("email"),                        # TODO

            # ── Internal ───────────────────────────────────────────────────────
            F.lit(None).cast("string").alias("employee_code"),            # TODO
            F.col("tr.TODO_BRANCH").alias("primary_branch"),              # TODO
            F.col("tr.TODO_OFFICER").alias("primary_officer"),            # TODO
            F.lit(None).cast("string").alias("commercial_officer"),       # TODO
            F.lit(None).cast("string").alias("customer_acquired_bank_code"),  # TODO
            F.lit(None).cast("string").alias("industry_code_naics"),      # TODO
            F.lit(None).cast("string").alias("legal_entity"),             # TODO
            F.lit(None).cast("string").alias("line_of_business"),         # TODO

            F.current_timestamp().alias("_standardized_at"),
        )
        .filter(F.col("source_customer_id").isNotNull())
        .dropDuplicates(["customer_number"])
    )
