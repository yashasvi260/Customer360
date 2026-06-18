# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | Review Auto-Resolver (gold_review_auto_resolved)
# MAGIC
# MAGIC Attempts to resolve borderline pairs from `gold_review_queue` using
# MAGIC additional signals that were NOT part of the FS scoring.
# MAGIC
# MAGIC ### Resolution rules (any single rule promotes a pair to confirmed)
# MAGIC
# MAGIC | Rule | Signal | Rationale |
# MAGIC |------|--------|-----------|
# MAGIC | `AR-1` | `mother_maiden_name` exact match (both non-null) | Highly specific personal fact; rarely shared between unrelated people |
# MAGIC | `AR-2` | `primary_branch` + `primary_officer` both match + `dob_near_miss` in review_reasons | Same RM opened what looks like a duplicate account for the same near-DOB person |
# MAGIC | `AR-3` | `legal_entity` exact match (non-trivial) + `line_of_business` match + name JW >= 0.70 | Non-personal accounts (businesses) matched on entity + LOB + partial name |
# MAGIC
# MAGIC Pairs that pass no rule stay in `gold_review_queue` for human resolution.

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Trivial / placeholder values that should NOT trigger AR-3
# ---------------------------------------------------------------------------
_EXCLUDED_ENTITIES = ("", "N/A", "NONE", "INDIVIDUAL", "PERSONAL")

# COMMAND ----------

@dlt.table(
    name="gold_review_auto_resolved",
    comment="Pairs promoted from gold_review_queue via additional-signal rules AR-1/AR-2/AR-3.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_review_auto_resolved():
    review   = dlt.read("gold_review_queue")
    unified  = dlt.read("silver_customer_unified")

    # Re-attach extended profile columns that aren't in review queue output
    extended = unified.select(
        "customer_number",
        "mother_maiden_name",
        "primary_branch",
        "primary_officer",
        "legal_entity",
        "line_of_business",
    )

    pairs = (
        review
        .join(
            extended.toDF(*[f"l_{c}" for c in extended.columns]),
            review.customer_number_l == F.col("l_customer_number"),
            "left",
        )
        .join(
            extended.toDF(*[f"r_{c}" for c in extended.columns]),
            review.customer_number_r == F.col("r_customer_number"),
            "left",
        )
        .drop("l_customer_number", "r_customer_number")
    )

    # ── AR-1: mother_maiden_name exact match ──────────────────────────────────
    ar1 = (
        F.col("l_mother_maiden_name").isNotNull() & (F.col("l_mother_maiden_name") != "") &
        F.col("r_mother_maiden_name").isNotNull() & (F.col("r_mother_maiden_name") != "") &
        (F.upper(F.trim(F.col("l_mother_maiden_name"))) ==
         F.upper(F.trim(F.col("r_mother_maiden_name"))))
    )

    # ── AR-2: same branch + officer + dob_near_miss ───────────────────────────
    ar2 = (
        F.col("l_primary_branch").isNotNull()  & (F.col("l_primary_branch")  != "") &
        F.col("r_primary_branch").isNotNull()  & (F.col("r_primary_branch")  != "") &
        F.col("l_primary_officer").isNotNull() & (F.col("l_primary_officer") != "") &
        F.col("r_primary_officer").isNotNull() & (F.col("r_primary_officer") != "") &
        (F.col("l_primary_branch")  == F.col("r_primary_branch"))  &
        (F.col("l_primary_officer") == F.col("r_primary_officer")) &
        F.col("review_reasons").contains("dob_near_miss")
    )

    # ── AR-3: legal_entity + line_of_business + name partial match ────────────
    non_trivial_entity = (
        F.col("l_legal_entity").isNotNull() & (F.col("l_legal_entity") != "") &
        F.col("r_legal_entity").isNotNull() & (F.col("r_legal_entity") != "") &
        ~F.upper(F.col("l_legal_entity")).isin(*_EXCLUDED_ENTITIES) &
        ~F.upper(F.col("r_legal_entity")).isin(*_EXCLUDED_ENTITIES)
    )
    ar3 = (
        non_trivial_entity &
        (F.upper(F.trim(F.col("l_legal_entity"))) ==
         F.upper(F.trim(F.col("r_legal_entity")))) &
        F.col("l_line_of_business").isNotNull() & F.col("r_line_of_business").isNotNull() &
        (F.upper(F.trim(F.col("l_line_of_business"))) ==
         F.upper(F.trim(F.col("r_line_of_business")))) &
        # jw_name_score >= 0.70 means names are close even if below 0.85 threshold
        F.col("jw_name_score").isNotNull() & (F.col("jw_name_score") >= 0.70)
    )

    resolved = (
        pairs
        .filter(ar1 | ar2 | ar3)
        .withColumn(
            "auto_resolve_rule",
            F.when(ar1, F.lit("AR-1_maiden_name"))
             .when(ar2, F.lit("AR-2_branch_officer_dob"))
             .when(ar3, F.lit("AR-3_entity_lob_name"))
        )
        .withColumn("match_tier",       F.lit("auto_resolved"))
        .withColumn("deterministic_rule", F.lit(None).cast("string"))
    )

    return (
        resolved
        .select(
            "customer_number_l",
            "customer_number_r",
            "match_tier",
            "deterministic_rule",
            "auto_resolve_rule",
            "fs_normalized",
            "fs_score_tax_id", "fs_score_name", "fs_score_dob",
            "fs_score_email",  "fs_score_phone", "fs_score_address",
            "review_reasons",
            F.current_timestamp().alias("_matched_at"),
        )
    )
