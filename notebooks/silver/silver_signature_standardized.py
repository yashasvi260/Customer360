# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver | Signature Standardized
# MAGIC
# MAGIC Source tables (bronze_dev.signature):
# MAGIC   cup00301f (c3) — core customer master
# MAGIC   cup00401f (c4) — address & contact
# MAGIC   cup01201f (c12) — legal entity / security
# MAGIC   cup02701f (c27) — extended attributes (maiden name, LOB)
# MAGIC
# MAGIC Output: canonical silver schema, source_system = "signature", source_priority = 1
# MAGIC customer_number namespaced as SIG_{CUNBR}

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F
from src.silver.canonical_schema import CANONICAL_FIELDS, SOURCE_PRIORITY, SOURCE_PREFIX

BRONZE = "bronze_dev"

def julian_to_date(col_name: str) -> F.Column:
    return F.to_date(
        F.date_add(
            F.lit("1900-01-01").cast("date"),
            (F.col(col_name).cast("long") - 2415021).cast("int"),
        )
    )

# COMMAND ----------

@dlt.table(
    name="silver_signature_standardized",
    comment="Signature source customer records standardized to canonical schema",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def silver_signature_standardized():
    c3  = dlt.read(f"{BRONZE}.signature.cup00301f").alias("c3")
    c4  = dlt.read(f"{BRONZE}.signature.cup00401f").alias("c4")
    c12 = dlt.read(f"{BRONZE}.signature.cup01201f").alias("c12")
    c27 = dlt.read(f"{BRONZE}.signature.cup02701f").alias("c27")

    return (
        c3
        .join(c4,  F.col("c3.CUNBR") == F.col("c4.CUCHBR"), "left")
        .join(c12, F.col("c3.CUNBR") == F.col("c12.CUNBR"),  "left")
        .join(c27, F.col("c3.CUNBR") == F.col("c27.CUNBR"),  "left")
        .select(
            # ── Identity ──────────────────────────────────────────────────────
            F.concat(F.lit(f"{SOURCE_PREFIX['signature']}_"), F.col("c3.CUNBR"))
             .alias("customer_number"),
            F.col("c3.CUNBR").alias("source_customer_id"),
            F.lit("signature").alias("source_system"),
            F.lit(SOURCE_PRIORITY["signature"]).alias("source_priority"),

            # ── Name ──────────────────────────────────────────────────────────
            F.col("c3.CUNA1").alias("full_name_raw"),
            F.when(F.col("c3.CUPERS") == "P", F.col("c4.CUCTIT")).alias("title"),
            F.when(F.col("c3.CUPERS") == "P", F.col("c4.CUCFNM")).alias("first_name"),
            F.when(F.col("c3.CUPERS") == "P", F.col("c4.CUCSNM")).alias("middle_name"),
            F.when(F.col("c3.CUPERS") == "P", F.col("c4.CUCLNM")).alias("last_name"),
            F.when(F.col("c3.CUPERS") == "P", F.col("c4.CUCCMP")).alias("last_name_complement"),
            F.col("c27.CUTHI5").alias("mother_maiden_name"),

            # ── Tax / Identity ─────────────────────────────────────────────────
            F.col("c3.CUSSNR").alias("tax_id"),
            F.col("c3.CUSSTY").alias("tax_id_type"),

            # ── Dates ─────────────────────────────────────────────────────────
            julian_to_date("c3.CUJDDT").alias("date_of_birth"),
            F.lit(None).cast("date").alias("date_of_death"),      # TEMP: confirm DOD column in c3
            julian_to_date("c3.CUJDDT").alias("customer_opening_date"),  # TEMP: confirm opening date column

            # ── Status / Type ──────────────────────────────────────────────────
            F.col("c3.CUSTAT").alias("customer_status"),
            F.col("c3.CUPERS").alias("customer_type"),
            F.when(F.col("c3.CUPOFF") == "OLB", F.lit("1")).otherwise(F.lit("0"))
             .alias("online_banking_profile_non_customer"),

            # ── Address ────────────────────────────────────────────────────────
            F.when(
                F.col("c4.CUCHNO") == "",
                F.concat_ws(" ", F.trim(F.col("c4.CUCRNM")), F.trim(F.col("c4.CUCSTR")))
            ).otherwise(
                F.concat_ws(" ", F.trim(F.col("c4.CUCHNO")), F.trim(F.col("c4.CUCSTR")))
            ).alias("address_line_1"),
            F.col("c4.CUCFNO").alias("appt_number"),
            F.col("c4.CUCTWN").alias("city"),
            F.col("c4.CUCSTA").alias("state_code"),
            F.col("c4.CUCZIP").alias("zip_standard"),
            F.col("c4.CUCZ1S").alias("zip_plus4"),
            F.col("c4.CUPROVC").alias("province_code"),
            F.col("c4.CUCPODE").alias("postal_code_intl"),
            F.col("c4.CUCNTY").alias("country_name"),
            F.col("c4.CUCNTRY2").alias("country_code_2"),
            F.col("c4.CUCNTRY3").alias("country_code_3"),

            # ── Contact ────────────────────────────────────────────────────────
            F.col("c3.CUCLPH").alias("phone_mobile"),
            F.col("c3.CUCHMPH").alias("phone_home"),
            F.col("c3.CUBOPH").alias("phone_business"),
            F.col("c3.CUEMA1").alias("email"),

            # ── Internal ───────────────────────────────────────────────────────
            F.col("c3.CUEMPL").alias("employee_code"),
            F.col("c3.CUBBRCH").alias("primary_branch"),
            F.col("c3.CUPOFF").alias("primary_officer"),
            F.col("c3.CUPOF2").alias("commercial_officer"),
            F.col("c3.CUUSR1").alias("customer_acquired_bank_code"),
            F.col("c3.CUSIC").alias("industry_code_naics"),
            F.col("c12.CULEGENTY").alias("legal_entity"),
            F.col("c27.CUTHI1").alias("line_of_business"),

            F.current_timestamp().alias("_standardized_at"),
        )
        .filter(F.col("source_customer_id").isNotNull())
        .dropDuplicates(["customer_number"])
    )
