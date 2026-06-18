# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | LPL Standardized
# MAGIC
# MAGIC Source tables (bronze_dev.lpl):
# MAGIC   client              — core customer identity  (TODO: confirm primary key column)
# MAGIC   account             — account-level data      (TODO: confirm join key to client)
# MAGIC   account_participant — participant linkage      (TODO: confirm join key)
# MAGIC
# MAGIC Output: canonical silver schema, source_system = "lpl", source_priority = 2
# MAGIC customer_number namespaced as LPL_{client_id}
# MAGIC
# MAGIC ── TODO CHECKLIST ────────────────────────────────────────────────────────
# MAGIC  [ ] Replace every TODO_* placeholder with the actual column name
# MAGIC  [ ] Confirm the join key between client ↔ account ↔ account_participant
# MAGIC  [ ] Confirm whether DOB is stored as Julian, ISO date, or epoch integer
# MAGIC  [ ] Confirm phone field names (mobile vs home vs business)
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
    name="silver_lpl_standardized",
    comment="LPL source customer records standardized to canonical schema. "
            "TODO columns are null until column mapping is confirmed.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def silver_lpl_standardized():
    client  = dlt.read(f"{BRONZE}.lpl.client").alias("cl")
    account = dlt.read(f"{BRONZE}.lpl.account").alias("ac")
    # account_participant available if needed for additional linkage
    # ap = dlt.read(f"{BRONZE}.lpl.account_participant").alias("ap")

    # TODO: replace TODO_CLIENT_ID with actual primary key column name
    # TODO: replace TODO_ACCT_JOIN_KEY with actual join key between account and client
    joined = (
        client
        .join(account, F.col("cl.TODO_CLIENT_ID") == F.col("ac.TODO_ACCT_JOIN_KEY"), "left")
    )

    return (
        joined
        .select(
            # ── Identity ──────────────────────────────────────────────────────
            F.concat(F.lit(f"{SOURCE_PREFIX['lpl']}_"), F.col("cl.TODO_CLIENT_ID"))
             .alias("customer_number"),
            F.col("cl.TODO_CLIENT_ID").cast("string").alias("source_customer_id"),
            F.lit("lpl").alias("source_system"),
            F.lit(SOURCE_PRIORITY["lpl"]).alias("source_priority"),

            # ── Name ──────────────────────────────────────────────────────────
            F.col("cl.TODO_FULL_NAME").alias("full_name_raw"),            # TODO
            F.lit(None).cast("string").alias("title"),                    # TODO
            F.col("cl.TODO_FIRST_NAME").alias("first_name"),              # TODO
            F.col("cl.TODO_MIDDLE_NAME").alias("middle_name"),            # TODO
            F.col("cl.TODO_LAST_NAME").alias("last_name"),                # TODO
            F.lit(None).cast("string").alias("last_name_complement"),     # TODO
            F.lit(None).cast("string").alias("mother_maiden_name"),       # TODO

            # ── Tax / Identity ─────────────────────────────────────────────────
            F.col("cl.TODO_SSN").alias("tax_id"),                         # TODO
            F.lit(None).cast("string").alias("tax_id_type"),              # TODO

            # ── Dates ─────────────────────────────────────────────────────────
            F.col("cl.TODO_DOB").cast("date").alias("date_of_birth"),     # TODO: may need Julian conversion
            F.lit(None).cast("date").alias("date_of_death"),              # TODO
            F.col("ac.TODO_OPEN_DATE").cast("date").alias("customer_opening_date"),  # TODO

            # ── Status / Type ──────────────────────────────────────────────────
            F.col("cl.TODO_STATUS").alias("customer_status"),             # TODO
            F.col("cl.TODO_CUST_TYPE").alias("customer_type"),            # TODO
            F.lit(None).cast("string").alias("online_banking_profile_non_customer"),  # TODO

            # ── Address ────────────────────────────────────────────────────────
            F.col("cl.TODO_ADDRESS").alias("address_line_1"),             # TODO
            F.lit(None).cast("string").alias("appt_number"),              # TODO
            F.col("cl.TODO_CITY").alias("city"),                          # TODO
            F.col("cl.TODO_STATE").alias("state_code"),                   # TODO
            F.col("cl.TODO_ZIP").alias("zip_standard"),                   # TODO
            F.lit(None).cast("string").alias("zip_plus4"),                # TODO
            F.lit(None).cast("string").alias("province_code"),            # TODO
            F.lit(None).cast("string").alias("postal_code_intl"),         # TODO
            F.lit(None).cast("string").alias("country_name"),             # TODO
            F.col("cl.TODO_COUNTRY_CODE").alias("country_code_2"),        # TODO
            F.lit(None).cast("string").alias("country_code_3"),           # TODO

            # ── Contact ────────────────────────────────────────────────────────
            F.col("cl.TODO_PHONE_MOBILE").alias("phone_mobile"),          # TODO
            F.col("cl.TODO_PHONE_HOME").alias("phone_home"),              # TODO
            F.col("cl.TODO_PHONE_BUS").alias("phone_business"),           # TODO
            F.col("cl.TODO_EMAIL").alias("email"),                        # TODO

            # ── Internal ───────────────────────────────────────────────────────
            F.lit(None).cast("string").alias("employee_code"),            # TODO
            F.col("ac.TODO_BRANCH").alias("primary_branch"),              # TODO
            F.col("ac.TODO_OFFICER").alias("primary_officer"),            # TODO
            F.lit(None).cast("string").alias("commercial_officer"),       # TODO
            F.lit(None).cast("string").alias("customer_acquired_bank_code"),  # TODO
            F.col("cl.TODO_INDUSTRY").alias("industry_code_naics"),       # TODO
            F.col("cl.TODO_LEGAL_ENTITY").alias("legal_entity"),          # TODO
            F.col("ac.TODO_LOB").alias("line_of_business"),               # TODO

            F.current_timestamp().alias("_standardized_at"),
        )
        .filter(F.col("source_customer_id").isNotNull())
        .dropDuplicates(["customer_number"])
    )
