# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold | Match Pair Generation
# MAGIC
# MAGIC ### Full resolution pipeline
# MAGIC ```
# MAGIC silver_customer_unified
# MAGIC     └─► blocking → candidate pairs
# MAGIC             ├─► Tier 1: deterministic rules ──────────────────────────────────────► ┐
# MAGIC             └─► Tier 2: Fellegi-Sunter scoring                                       │
# MAGIC                     ├─► score >= 0.75 (confirmed) ────────────────────────────────► ├─► gold_match_joint
# MAGIC                     └─► score 0.55-0.75 → add_review_reason ──► gold_review_queue   │     (feeds clustering)
# MAGIC                                                                        │              │
# MAGIC                                               gold_review_auto_resolved ◄────────────┤
# MAGIC                                               (additional signals pass) ─────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### DLT tables produced here
# MAGIC | Table | Contents |
# MAGIC |-------|----------|
# MAGIC | `gold_scored_pairs` | All candidate pairs at/above REVIEW_THRESHOLD with FS scores. Intermediate — not for direct consumption. |
# MAGIC | `gold_match_joint` | Deterministic + FS-confirmed + auto-resolved pairs |
# MAGIC | `gold_review_queue` | Borderline pairs with review_reasons (for human/app resolution) |

# COMMAND ----------

import dlt
import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

from pyspark.sql import functions as F
from src.matching.blocking import add_blocking_keys, explode_to_block_pairs
from src.matching.scoring import (
    apply_deterministic_rules,
    add_fs_scores,
    add_review_reason,
    MATCH_THRESHOLD,
    REVIEW_THRESHOLD,
)

# COMMAND ----------

# Columns used in FS scoring
_SCORING_COLS = [
    "customer_number",
    "full_name_raw", "first_name", "last_name",
    "tax_id", "date_of_birth",
    "email",
    "phone_mobile", "phone_home", "phone_business",
    "address_line_1", "state_code", "zip_standard",
]

# Extra columns carried through for auto-resolution (not used in FS scoring)
_EXTENDED_COLS = [
    "mother_maiden_name",
    "primary_branch",
    "primary_officer",
    "legal_entity",
    "line_of_business",
]

_PROFILE_COLS = _SCORING_COLS + _EXTENDED_COLS

# Final output shape for gold_match_joint
_MATCH_OUTPUT_COLS = [
    "customer_number_l", "customer_number_r",
    "match_tier", "deterministic_rule",
    "fs_normalized",
    "fs_score_tax_id", "fs_score_name", "fs_score_dob",
    "fs_score_email", "fs_score_phone", "fs_score_address",
    "_matched_at",
]

# Final output shape for gold_review_queue and gold_scored_pairs (superset)
_REVIEW_OUTPUT_COLS = _MATCH_OUTPUT_COLS + ["review_reasons", "jw_name_score"]


# ---------------------------------------------------------------------------
# Shared helper — build candidate pairs with full profiles attached
# ---------------------------------------------------------------------------

def _build_candidate_pairs(unified):
    with_keys  = add_blocking_keys(unified)
    block_rows = explode_to_block_pairs(with_keys)

    raw_pairs = (
        block_rows.alias("bl")
        .join(block_rows.alias("br"), on="block_key")
        .filter(F.col("bl.customer_number") < F.col("br.customer_number"))
        .select(
            F.col("bl.customer_number").alias("customer_number_l"),
            F.col("br.customer_number").alias("customer_number_r"),
            F.col("block_key"),
        )
        .dropDuplicates(["customer_number_l", "customer_number_r"])
    )

    profile   = unified.select(*_PROFILE_COLS)
    l_profile = profile.toDF(*[f"l_{c}" for c in _PROFILE_COLS])
    r_profile = profile.toDF(*[f"r_{c}" for c in _PROFILE_COLS])

    return (
        raw_pairs
        .join(l_profile, raw_pairs.customer_number_l == F.col("l_customer_number"), "inner")
        .join(r_profile, raw_pairs.customer_number_r == F.col("r_customer_number"), "inner")
        .drop("l_customer_number", "r_customer_number")
    )


def _score_pairs(pairs):
    """Apply deterministic rules then FS scoring. Returns fully scored DataFrame."""
    with_det = apply_deterministic_rules(pairs)
    non_det  = with_det.filter(~F.col("is_deterministic_match"))
    det      = with_det.filter( F.col("is_deterministic_match"))

    scored_non_det = add_fs_scores(non_det)

    # Deterministic pairs bypass scoring — set sentinel values
    det_scored = (
        det
        .withColumn("fs_normalized",    F.lit(1.0))
        .withColumn("match_tier",       F.lit("deterministic"))
        .withColumn("fs_score_tax_id",  F.lit(None).cast("double"))
        .withColumn("fs_score_name",    F.lit(None).cast("double"))
        .withColumn("fs_score_dob",     F.lit(None).cast("double"))
        .withColumn("fs_score_email",   F.lit(None).cast("double"))
        .withColumn("fs_score_phone",   F.lit(None).cast("double"))
        .withColumn("fs_score_address", F.lit(None).cast("double"))
        .withColumn("jw_name_score",    F.lit(None).cast("double"))
        .withColumn("fs_raw",           F.lit(None).cast("double"))
    )

    return det_scored.unionByName(scored_non_det, allowMissingColumns=True)


# ---------------------------------------------------------------------------
# DLT table 0 (intermediate) — gold_scored_pairs
#
# Blocking + FS scoring runs ONCE here.
# gold_review_queue and gold_match_joint both read from this table;
# they do NOT re-derive pairs independently.
#
# review_reasons is populated for all candidates — spurious tags on
# deterministic/confirmed pairs are harmless since those rows are never
# read through gold_review_queue.
# ---------------------------------------------------------------------------

@dlt.table(
    name="gold_scored_pairs",
    comment="Intermediate: all candidate pairs at/above REVIEW_THRESHOLD with FS scores and "
            "review_reasons. Consumed by gold_review_queue and gold_match_joint. "
            "Blocking and scoring run exactly once here.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_scored_pairs():
    unified = dlt.read("silver_customer_unified")
    pairs   = _build_candidate_pairs(unified)
    scored  = _score_pairs(pairs)

    # Discard clear non-matches early to keep the intermediate table small
    candidates = scored.filter(
        (F.col("match_tier") == "deterministic") |
        (F.col("fs_normalized") >= REVIEW_THRESHOLD)
    )

    return (
        add_review_reason(candidates)
        .select(
            *[c for c in _REVIEW_OUTPUT_COLS if c != "_matched_at"],
            F.current_timestamp().alias("_matched_at"),
        )
    )


# ---------------------------------------------------------------------------
# DLT table 1 — gold_review_queue
# Borderline pairs with reasons. Written first; auto-resolver reads this.
# ---------------------------------------------------------------------------

@dlt.table(
    name="gold_review_queue",
    comment="Borderline pairs (0.55–0.75 FS score) with tagged review_reasons. "
            "Human/app resolution feed: query this ANTI JOIN gold_review_auto_resolved.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_review_queue():
    return (
        dlt.read("gold_scored_pairs")
        .filter(
            (F.col("match_tier") == "review") &
            (F.col("fs_normalized") >= REVIEW_THRESHOLD) &
            (F.col("fs_normalized") <  MATCH_THRESHOLD)
        )
    )


# ---------------------------------------------------------------------------
# DLT table 2 — gold_review_auto_resolved
# Defined in notebooks/gold/gold_review_auto_resolved.py (imported by pipeline)
# Referenced here for documentation only.
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# DLT table 3 — gold_match_joint
# Deterministic + FS-confirmed + auto-resolved. This is what clustering consumes.
# ---------------------------------------------------------------------------

@dlt.table(
    name="gold_match_joint",
    comment="All confirmed match pairs: deterministic rules + FS >= 0.75 + auto-resolved review pairs.",
    table_properties={"pipelines.autoOptimize.managed": "true"},
)
def gold_match_joint():
    scored = dlt.read("gold_scored_pairs")

    base_confirmed = scored.filter(
        (F.col("match_tier") == "deterministic") |
        (F.col("fs_normalized") >= MATCH_THRESHOLD)
    )

    # Auto-resolved pairs promoted from review queue
    auto_resolved = dlt.read("gold_review_auto_resolved")

    return (
        base_confirmed
        .unionByName(auto_resolved, allowMissingColumns=True)
        .dropDuplicates(["customer_number_l", "customer_number_r"])
        .select(
            *[c for c in _MATCH_OUTPUT_COLS if c != "_matched_at"],
            F.current_timestamp().alias("_matched_at"),
        )
    )
