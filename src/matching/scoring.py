"""
Entity resolution scoring — tiered deterministic + Fellegi-Sunter probabilistic.

Tier 1 — Deterministic (short-circuit, no scoring needed):
    Rule A: tax_id exact match (both non-null)
    Rule B: email exact match + date_of_birth exact match
    Rule C: full_name exact match + date_of_birth exact match + zip exact match

Tier 2 — Probabilistic (Fellegi-Sunter log-likelihood):
    Each field contributes log2(m/u) when it agrees, log2((1-m)/(1-u)) when it disagrees.
    Null fields are excluded from both numerator and denominator (treated as missing evidence).
    Score is normalized to [0, 1] against theoretical min/max for the observed fields.
    tax_id:  fuzzy — JW >= 0.95 scores as agree, else disagree (partial transposition credit)
    dob:     exact=agree, within 365 days=weak-agree (0.3 weight), else disagree
    phone:   last-7-digit match across any phone type (area codes change)
    name:    JW >= 0.85 on best available name string

Tier 3 — Review queue:
    0.55 <= normalized_score < MATCH_THRESHOLD  → match_tier = "review"
    normalized_score >= MATCH_THRESHOLD         → match_tier = "confirmed"
    normalized_score <  REVIEW_THRESHOLD        → dropped
"""

import math
import unicodedata

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# ---------------------------------------------------------------------------
# Jaro-Winkler — pure Python, no external deps
# ---------------------------------------------------------------------------

def _jaro(s1: str, s2: str) -> float:
    if s1 == s2:
        return 1.0
    l1, l2 = len(s1), len(s2)
    if l1 == 0 or l2 == 0:
        return 0.0
    match_dist = max(max(l1, l2) // 2 - 1, 0)

    s1_flags = [False] * l1
    s2_flags = [False] * l2
    matches = 0

    for i, c in enumerate(s1):
        lo = max(0, i - match_dist)
        hi = min(i + match_dist + 1, l2)
        for j in range(lo, hi):
            if s2_flags[j] or c != s2[j]:
                continue
            s1_flags[i] = True
            s2_flags[j] = True
            matches += 1
            break

    if matches == 0:
        return 0.0

    transpositions = 0
    k = 0
    for i, matched in enumerate(s1_flags):
        if not matched:
            continue
        while not s2_flags[k]:
            k += 1
        if s1[i] != s2[k]:
            transpositions += 1
        k += 1

    return (matches / l1 + matches / l2 + (matches - transpositions / 2) / matches) / 3


def _normalize(s: str) -> str:
    return unicodedata.normalize("NFKD", s).upper().strip()


def jaro_winkler(s1: str | None, s2: str | None, p: float = 0.1) -> float:
    """Public, pure-Python Jaro-Winkler. Safe for None inputs. Used in UDF and unit tests."""
    if s1 is None or s2 is None:
        return 0.0
    s1, s2 = _normalize(s1), _normalize(s2)
    if not s1 or not s2:
        return 0.0
    j = _jaro(s1, s2)
    prefix = sum(1 for a, b in zip(s1[:4], s2[:4]) if a == b)
    return min(j + prefix * p * (1 - j), 1.0)


_jw_udf = F.udf(jaro_winkler, DoubleType())


# ---------------------------------------------------------------------------
# Fellegi-Sunter parameters
# m = P(field agrees | true match)
# u = P(field agrees | random non-match)   ← inversely proportional to cardinality
# ---------------------------------------------------------------------------

_FS: dict[str, tuple[float, float]] = {
    #  field           m      u
    "tax_id":        (0.95, 1e-8),   # SSN: ~330M in use → u ≈ 3e-9; conservative 1e-8
    "name":          (0.90, 5e-3),   # full name: some collision on common names
    "date_of_birth": (0.90, 3e-5),   # ~1/30000 random DOB pairs collide
    "email":         (0.85, 1e-6),   # email: essentially unique
    "phone":         (0.80, 1e-4),   # last-7 digits: moderately unique
    "address":       (0.70, 1e-2),   # street address: less unique
}

# Per-field log weights (computed once at import)
_LOG_AGREE    = {f: math.log2(m / u)           for f, (m, u) in _FS.items()}
_LOG_DISAGREE = {f: math.log2((1 - m) / (1 - u)) for f, (m, u) in _FS.items()}

# Theoretical score bounds (all fields present and all agree / all disagree)
_SCORE_MAX = sum(_LOG_AGREE.values())
_SCORE_MIN = sum(_LOG_DISAGREE.values())

# Thresholds (in normalized [0,1] space)
MATCH_THRESHOLD  = 0.75   # confirmed match
REVIEW_THRESHOLD = 0.55   # borderline — needs review


def _normalize_score(raw: float, active_fields: list[str]) -> float:
    """Normalize raw log-likelihood sum to [0,1] using bounds for observed fields only."""
    if not active_fields:
        return 0.0
    lo = sum(_LOG_DISAGREE[f] for f in active_fields)
    hi = sum(_LOG_AGREE[f]    for f in active_fields)
    if hi == lo:
        return 0.0
    return (raw - lo) / (hi - lo)


# ---------------------------------------------------------------------------
# Deterministic rules (Tier 1)
# ---------------------------------------------------------------------------

def apply_deterministic_rules(pairs: DataFrame) -> DataFrame:
    """
    Tag pairs that satisfy a hard deterministic rule.
    Returns the input DataFrame with a boolean column `is_deterministic_match`
    and a string column `deterministic_rule` (None if no rule fired).
    """
    norm_tax  = lambda c: F.upper(F.regexp_replace(F.col(c), r"[^0-9A-Z]", ""))
    norm_mail = lambda c: F.lower(F.trim(F.col(c)))

    tax_both_present = (
        F.col("l_tax_id").isNotNull() & (F.col("l_tax_id") != "") &
        F.col("r_tax_id").isNotNull() & (F.col("r_tax_id") != "")
    )
    email_both_present = (
        F.col("l_email").isNotNull() & (F.col("l_email") != "") &
        F.col("r_email").isNotNull() & (F.col("r_email") != "")
    )
    dob_both_present = (
        F.col("l_date_of_birth").isNotNull() &
        F.col("r_date_of_birth").isNotNull()
    )
    zip_both_present = (
        F.col("l_zip_standard").isNotNull() & (F.col("l_zip_standard") != "") &
        F.col("r_zip_standard").isNotNull() & (F.col("r_zip_standard") != "")
    )

    rule_a = tax_both_present  & (norm_tax("l_tax_id") == norm_tax("r_tax_id"))
    rule_b = email_both_present & dob_both_present \
           & (norm_mail("l_email") == norm_mail("r_email")) \
           & (F.col("l_date_of_birth") == F.col("r_date_of_birth"))
    rule_c = dob_both_present & zip_both_present \
           & (F.col("l_date_of_birth") == F.col("r_date_of_birth")) \
           & (F.left(F.col("l_zip_standard"), F.lit(5)) == F.left(F.col("r_zip_standard"), F.lit(5))) \
           & (_jw_udf(
                F.coalesce(F.col("l_full_name_raw"), F.concat_ws(" ", F.col("l_first_name"), F.col("l_last_name"))),
                F.coalesce(F.col("r_full_name_raw"), F.concat_ws(" ", F.col("r_first_name"), F.col("r_last_name"))),
             ) >= 0.92)

    return (
        pairs
        .withColumn(
            "deterministic_rule",
            F.when(rule_a, F.lit("rule_a_tax_id"))
             .when(rule_b, F.lit("rule_b_email_dob"))
             .when(rule_c, F.lit("rule_c_name_dob_zip"))
             .otherwise(F.lit(None).cast("string"))
        )
        .withColumn("is_deterministic_match", F.col("deterministic_rule").isNotNull())
    )


# ---------------------------------------------------------------------------
# Probabilistic scoring (Tier 2) — Fellegi-Sunter
# ---------------------------------------------------------------------------

def add_fs_scores(pairs: DataFrame) -> DataFrame:
    """
    Compute per-field agree/disagree log scores and a normalized composite.
    Null fields contribute 0 to the raw score and are excluded from normalization bounds.

    Output columns added:
        fs_score_*       — per-field log score (None if field missing on either side)
        fs_raw           — sum of non-null field scores
        fs_active_fields — comma-separated list of fields that contributed
        fs_normalized    — score in [0,1]; use this for thresholding
        match_tier       — "confirmed" | "review" | "no_match"
    """
    norm_digits = lambda c: F.regexp_replace(F.col(c), r"[^\d]", "")

    def _best_name(side: str) -> F.Column:
        return F.coalesce(
            F.col(f"{side}_full_name_raw"),
            F.concat_ws(" ", F.col(f"{side}_first_name"), F.col(f"{side}_last_name")),
        )

    def _best_phone(side: str) -> F.Column:
        # Last 7 digits of whichever phone type is non-null
        return F.coalesce(
            F.when(norm_digits(f"{side}_phone_mobile")  .isNotNull() & (norm_digits(f"{side}_phone_mobile")   != ""), F.right(norm_digits(f"{side}_phone_mobile"),   F.lit(7))),
            F.when(norm_digits(f"{side}_phone_home")    .isNotNull() & (norm_digits(f"{side}_phone_home")     != ""), F.right(norm_digits(f"{side}_phone_home"),     F.lit(7))),
            F.when(norm_digits(f"{side}_phone_business").isNotNull() & (norm_digits(f"{side}_phone_business") != ""), F.right(norm_digits(f"{side}_phone_business"), F.lit(7))),
        )

    la, ld = _LOG_AGREE, _LOG_DISAGREE

    df = (
        pairs
        # ── tax_id: JW >= 0.95 on digit-only string counts as agree ──────────
        .withColumn(
            "fs_score_tax_id",
            F.when(
                F.col("l_tax_id").isNotNull() & (F.col("l_tax_id") != "") &
                F.col("r_tax_id").isNotNull() & (F.col("r_tax_id") != ""),
                F.when(
                    _jw_udf(
                        F.regexp_replace(F.col("l_tax_id"), r"[^0-9]", ""),
                        F.regexp_replace(F.col("r_tax_id"), r"[^0-9]", ""),
                    ) >= 0.95,
                    F.lit(la["tax_id"])
                ).otherwise(F.lit(ld["tax_id"]))
            )  # null if either side missing → excluded from normalization
        )
        # ── name: JW on best available name string ───────────────────────────
        # concat_ws returns "" (not null) when all parts are null — guard explicitly
        .withColumn("_best_name_l", _best_name("l"))
        .withColumn("_best_name_r", _best_name("r"))
        # Compute JW only when both sides have non-empty name data
        .withColumn("_jw_name",
            F.when(
                F.col("_best_name_l").isNotNull() & (F.col("_best_name_l") != "") &
                F.col("_best_name_r").isNotNull() & (F.col("_best_name_r") != ""),
                _jw_udf(F.col("_best_name_l"), F.col("_best_name_r"))
            )
        )
        .withColumn(
            "fs_score_name",
            F.when(
                F.col("_best_name_l").isNotNull() & (F.col("_best_name_l") != "") &
                F.col("_best_name_r").isNotNull() & (F.col("_best_name_r") != ""),
                F.when(F.col("_jw_name") >= 0.85, F.lit(la["name"]))
                 .otherwise(F.lit(ld["name"]))
            )
        )
        # ── dob: exact=agree, within 365 days=partial (0.3 * agree weight) ──
        .withColumn(
            "fs_score_dob",
            F.when(
                F.col("l_date_of_birth").isNotNull() & F.col("r_date_of_birth").isNotNull(),
                F.when(
                    F.col("l_date_of_birth") == F.col("r_date_of_birth"),
                    F.lit(la["date_of_birth"])
                ).when(
                    F.abs(F.datediff(F.col("l_date_of_birth"), F.col("r_date_of_birth"))) <= 365,
                    F.lit(la["date_of_birth"] * 0.3)
                ).otherwise(F.lit(ld["date_of_birth"]))
            )
        )
        # ── email: case-insensitive exact ─────────────────────────────────────
        .withColumn(
            "fs_score_email",
            F.when(
                F.col("l_email").isNotNull() & (F.col("l_email") != "") &
                F.col("r_email").isNotNull() & (F.col("r_email") != ""),
                F.when(
                    F.lower(F.trim(F.col("l_email"))) == F.lower(F.trim(F.col("r_email"))),
                    F.lit(la["email"])
                ).otherwise(F.lit(ld["email"]))
            )
        )
        # ── phone: last-7-digit match on any phone type cross-pair ───────────
        .withColumn("_l_phone7", _best_phone("l"))
        .withColumn("_r_phone7", _best_phone("r"))
        .withColumn(
            "fs_score_phone",
            F.when(
                F.col("_l_phone7").isNotNull() & F.col("_r_phone7").isNotNull(),
                F.when(F.col("_l_phone7") == F.col("_r_phone7"), F.lit(la["phone"]))
                 .otherwise(F.lit(ld["phone"]))
            )
        )
        # ── address: JW on address_line_1 ────────────────────────────────────
        .withColumn(
            "fs_score_address",
            F.when(
                F.col("l_address_line_1").isNotNull() & (F.col("l_address_line_1") != "") &
                F.col("r_address_line_1").isNotNull() & (F.col("r_address_line_1") != ""),
                F.when(
                    _jw_udf(F.col("l_address_line_1"), F.col("r_address_line_1")) >= 0.80,
                    F.lit(la["address"])
                ).otherwise(F.lit(ld["address"]))
            )
        )
    )

    # Raw sum of non-null field scores
    fs_fields = ["tax_id", "name", "date_of_birth", "email", "phone", "address"]
    score_cols = [f"fs_score_{f.replace('date_of_birth','dob')}" for f in fs_fields]
    # Map back to consistent names
    col_map = {
        "tax_id": "fs_score_tax_id",
        "name": "fs_score_name",
        "date_of_birth": "fs_score_dob",
        "email": "fs_score_email",
        "phone": "fs_score_phone",
        "address": "fs_score_address",
    }

    raw_sum = sum(F.coalesce(F.col(col_map[f]), F.lit(0.0)) for f in fs_fields)

    # Active weight bounds (fields present on both sides)
    active_max = sum(
        F.when(F.col(col_map[f]).isNotNull(), F.lit(_LOG_AGREE[f])).otherwise(F.lit(0.0))
        for f in fs_fields
    )
    active_min = sum(
        F.when(F.col(col_map[f]).isNotNull(), F.lit(_LOG_DISAGREE[f])).otherwise(F.lit(0.0))
        for f in fs_fields
    )

    df = (
        df
        .withColumn("fs_raw", raw_sum)
        .withColumn(
            "fs_normalized",
            F.when(
                (active_max - active_min) > 0,
                (F.col("fs_raw") - active_min) / (active_max - active_min)
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "match_tier",
            F.when(F.col("fs_normalized") >= MATCH_THRESHOLD,  F.lit("confirmed"))
             .when(F.col("fs_normalized") >= REVIEW_THRESHOLD,  F.lit("review"))
             .otherwise(F.lit("no_match"))
        )
        # keep jw_name_score for review_reason and debugging
        .withColumnRenamed("_jw_name", "jw_name_score")
        .drop("_best_name_l", "_best_name_r", "_l_phone7", "_r_phone7")
    )

    return df


# ---------------------------------------------------------------------------
# Review reason tagging
# ---------------------------------------------------------------------------

def add_review_reason(df: DataFrame) -> DataFrame:
    """
    Call this AFTER add_fs_scores on pairs that landed in the review tier.
    Adds `review_reasons` (comma-separated) explaining WHY the pair is ambiguous.

    Reasons:
        missing_tax_id     — SSN absent on one or both sides (biggest blocker)
        dob_near_miss      — DOB present but off by 1–365 days (likely data entry error)
        name_variant       — name JW in [0.70, 0.85) — close but below threshold
        name_missing       — no name data on one or both sides
        email_mismatch     — both have email but they differ
        phone_mismatch     — both have a phone but last-7 digits differ
        low_data_confidence— fewer than 2 fields were scoreable (sparse record)
    """
    reasons: list[F.Column] = [
        F.when(
            F.col("fs_score_tax_id").isNull(),
            F.lit("missing_tax_id")
        ),
        F.when(
            F.col("fs_score_dob").isNotNull() &
            (F.col("fs_score_dob") > F.lit(_LOG_DISAGREE["date_of_birth"])) &
            (F.col("fs_score_dob") < F.lit(_LOG_AGREE["date_of_birth"])),
            F.lit("dob_near_miss")
        ),
        F.when(
            F.col("jw_name_score").isNotNull() &
            (F.col("jw_name_score") >= 0.70) &
            (F.col("jw_name_score") < 0.85),
            F.lit("name_variant")
        ),
        F.when(
            F.col("fs_score_name").isNull(),
            F.lit("name_missing")
        ),
        F.when(
            F.col("fs_score_email").isNotNull() &
            (F.col("fs_score_email") == F.lit(_LOG_DISAGREE["email"])),
            F.lit("email_mismatch")
        ),
        F.when(
            F.col("fs_score_phone").isNotNull() &
            (F.col("fs_score_phone") == F.lit(_LOG_DISAGREE["phone"])),
            F.lit("phone_mismatch")
        ),
    ]

    # Count scoreable fields (non-null scores)
    score_cols = [
        "fs_score_tax_id", "fs_score_name", "fs_score_dob",
        "fs_score_email", "fs_score_phone", "fs_score_address",
    ]
    active_count = sum(
        F.when(F.col(c).isNotNull(), F.lit(1)).otherwise(F.lit(0))
        for c in score_cols
    )

    reasons.append(
        F.when(active_count < 2, F.lit("low_data_confidence"))
    )

    # concat_ws natively skips null columns — no cleanup needed
    reason_col = F.concat_ws(",", *reasons)

    return df.withColumn("review_reasons", reason_col)
