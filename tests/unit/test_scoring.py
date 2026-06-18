"""
Unit tests for src/matching/scoring.py

Coverage:
  - jaro_winkler: edge cases (None, empty, identical, transposition, unicode, prefix bonus)
  - Fellegi-Sunter constants: weights and normalization bounds are self-consistent
  - apply_deterministic_rules: each rule fires correctly and doesn't fire on near-misses
  - add_fs_scores: per-field scoring, null exclusion, DOB near-miss, phone last-7, match_tier
  - Integration: realistic match/no-match/review scenarios end-to-end
"""

import math
import pytest
from datetime import date

from pyspark.sql import Row
from pyspark.sql import functions as F

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from src.matching.scoring import (
    jaro_winkler,
    _LOG_AGREE,
    _LOG_DISAGREE,
    _FS,
    apply_deterministic_rules,
    add_fs_scores,
    MATCH_THRESHOLD,
    REVIEW_THRESHOLD,
)


# ── Helpers ──────────────────────────────────────────────────────────────────

from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, DateType
)

_PAIR_SCHEMA = StructType([
    StructField("customer_number_l",       StringType(),  True),
    StructField("customer_number_r",       StringType(),  True),
    StructField("block_key",               StringType(),  True),
    StructField("is_deterministic_match",  BooleanType(), True),
    StructField("deterministic_rule",      StringType(),  True),
    StructField("l_customer_number",       StringType(),  True),
    StructField("r_customer_number",       StringType(),  True),
    StructField("l_full_name_raw",         StringType(),  True),
    StructField("r_full_name_raw",         StringType(),  True),
    StructField("l_first_name",            StringType(),  True),
    StructField("r_first_name",            StringType(),  True),
    StructField("l_last_name",             StringType(),  True),
    StructField("r_last_name",             StringType(),  True),
    StructField("l_tax_id",               StringType(),  True),
    StructField("r_tax_id",               StringType(),  True),
    StructField("l_date_of_birth",         DateType(),    True),
    StructField("r_date_of_birth",         DateType(),    True),
    StructField("l_email",                 StringType(),  True),
    StructField("r_email",                 StringType(),  True),
    StructField("l_phone_mobile",          StringType(),  True),
    StructField("r_phone_mobile",          StringType(),  True),
    StructField("l_phone_home",            StringType(),  True),
    StructField("r_phone_home",            StringType(),  True),
    StructField("l_phone_business",        StringType(),  True),
    StructField("r_phone_business",        StringType(),  True),
    StructField("l_address_line_1",        StringType(),  True),
    StructField("r_address_line_1",        StringType(),  True),
    StructField("l_zip_standard",          StringType(),  True),
    StructField("r_zip_standard",          StringType(),  True),
    StructField("l_state_code",            StringType(),  True),
    StructField("r_state_code",            StringType(),  True),
])


def make_pair(spark, **overrides):
    """Build a single-row DataFrame with both l_* and r_* profile columns."""
    defaults = dict(
        customer_number_l="C001", customer_number_r="C002", block_key="bk_test",
        is_deterministic_match=False, deterministic_rule=None,
        l_customer_number="C001", r_customer_number="C002",
        l_full_name_raw=None, r_full_name_raw=None,
        l_first_name=None, r_first_name=None,
        l_last_name=None,  r_last_name=None,
        l_tax_id=None,     r_tax_id=None,
        l_date_of_birth=None, r_date_of_birth=None,
        l_email=None,      r_email=None,
        l_phone_mobile=None, r_phone_mobile=None,
        l_phone_home=None,   r_phone_home=None,
        l_phone_business=None, r_phone_business=None,
        l_address_line_1=None, r_address_line_1=None,
        l_zip_standard=None,   r_zip_standard=None,
        l_state_code=None,     r_state_code=None,
    )
    defaults.update(overrides)
    return spark.createDataFrame([Row(**defaults)], schema=_PAIR_SCHEMA)


def scalar(df, col: str):
    return df.select(col).first()[col]


# ═══════════════════════════════════════════════════════════════════════════════
# 1. jaro_winkler — pure Python function
# ═══════════════════════════════════════════════════════════════════════════════

class TestJaroWinkler:
    def test_identical_strings(self):
        assert jaro_winkler("JOHN SMITH", "JOHN SMITH") == 1.0

    def test_none_left(self):
        assert jaro_winkler(None, "JOHN SMITH") == 0.0

    def test_none_right(self):
        assert jaro_winkler("JOHN SMITH", None) == 0.0

    def test_both_none(self):
        assert jaro_winkler(None, None) == 0.0

    def test_empty_string(self):
        assert jaro_winkler("", "SMITH") == 0.0

    def test_both_empty(self):
        assert jaro_winkler("", "") == 0.0

    def test_completely_different(self):
        score = jaro_winkler("JOHN", "ZZZZ")
        assert score < 0.5

    def test_transposition_ssn(self):
        # 123456789 vs 123456798 — one transposed digit at end
        score = jaro_winkler("123456789", "123456798")
        assert score >= 0.95, f"Expected >= 0.95 for near-SSN, got {score:.4f}"

    def test_name_variant_maiden_vs_married(self):
        # Smith vs Smyth — soundalike
        score = jaro_winkler("SMITH", "SMYTH")
        assert score >= 0.85, f"Expected >= 0.85 for SMITH/SMYTH, got {score:.4f}"

    def test_prefix_bonus(self):
        # Winkler prefix bonus: shared prefix boosts score
        score_with_prefix    = jaro_winkler("JOHNSEN", "JOHNSON")
        score_without_prefix = jaro_winkler("NEHSNJO", "NOSNHOJ")  # scrambled, no prefix match
        assert score_with_prefix > score_without_prefix

    def test_unicode_normalization(self):
        # Accented characters should normalize to ASCII equivalents
        score = jaro_winkler("JOSE", "JOSÉ")
        assert score >= 0.95, f"Expected >= 0.95 after unicode normalization, got {score:.4f}"

    def test_case_insensitive(self):
        assert jaro_winkler("john smith", "JOHN SMITH") == 1.0

    def test_single_char_match(self):
        assert jaro_winkler("A", "A") == 1.0

    def test_single_char_no_match(self):
        assert jaro_winkler("A", "B") == 0.0

    def test_score_capped_at_1(self):
        assert jaro_winkler("TEST", "TEST") <= 1.0

    def test_score_non_negative(self):
        assert jaro_winkler("COMPLETELY", "DIFFERENT") >= 0.0


# ═══════════════════════════════════════════════════════════════════════════════
# 2. Fellegi-Sunter constants
# ═══════════════════════════════════════════════════════════════════════════════

class TestFSConstants:
    def test_all_fields_present(self):
        expected = {"tax_id", "name", "date_of_birth", "email", "phone", "address"}
        assert set(_FS.keys()) == expected

    def test_m_greater_than_u(self):
        for field, (m, u) in _FS.items():
            assert m > u, f"{field}: m must exceed u (m={m}, u={u})"

    def test_log_agree_positive(self):
        for field, w in _LOG_AGREE.items():
            assert w > 0, f"{field}: log_agree weight must be positive"

    def test_log_disagree_negative(self):
        for field, w in _LOG_DISAGREE.items():
            assert w < 0, f"{field}: log_disagree weight must be negative"

    def test_tax_id_highest_agree_weight(self):
        # SSN should be the most discriminating field
        assert _LOG_AGREE["tax_id"] == max(_LOG_AGREE.values())

    def test_address_lowest_agree_weight(self):
        assert _LOG_AGREE["address"] == min(_LOG_AGREE.values())

    def test_score_max_gt_min(self):
        score_max = sum(_LOG_AGREE.values())
        score_min = sum(_LOG_DISAGREE.values())
        assert score_max > score_min


# ═══════════════════════════════════════════════════════════════════════════════
# 3. apply_deterministic_rules
# ═══════════════════════════════════════════════════════════════════════════════

class TestDeterministicRules:
    def test_rule_a_exact_ssn(self, spark):
        df = make_pair(spark, l_tax_id="123456789", r_tax_id="123456789")
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is True
        assert scalar(result, "deterministic_rule") == "rule_a_tax_id"

    def test_rule_a_ssn_with_dashes(self, spark):
        # Hyphens stripped before comparison
        df = make_pair(spark, l_tax_id="123-45-6789", r_tax_id="123456789")
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is True

    def test_rule_a_different_ssn(self, spark):
        df = make_pair(spark, l_tax_id="123456789", r_tax_id="987654321")
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False

    def test_rule_a_null_ssn(self, spark):
        df = make_pair(spark, l_tax_id=None, r_tax_id="123456789")
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False

    def test_rule_b_email_and_dob(self, spark):
        df = make_pair(spark,
            l_email="john@example.com", r_email="JOHN@EXAMPLE.COM",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is True
        assert scalar(result, "deterministic_rule") == "rule_b_email_dob"

    def test_rule_b_email_match_dob_mismatch(self, spark):
        df = make_pair(spark,
            l_email="john@example.com", r_email="john@example.com",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1981, 5, 15),
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False

    def test_rule_b_email_mismatch_dob_match(self, spark):
        df = make_pair(spark,
            l_email="john@example.com", r_email="jane@example.com",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False

    def test_rule_c_name_dob_zip(self, spark):
        df = make_pair(spark,
            l_full_name_raw="John Smith",  r_full_name_raw="John Smith",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
            l_zip_standard="12345",        r_zip_standard="12345",
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is True
        assert scalar(result, "deterministic_rule") == "rule_c_name_dob_zip"

    def test_rule_c_zip_prefix_only_matches(self, spark):
        # Zip+4 vs Zip5 — first 5 chars match
        df = make_pair(spark,
            l_full_name_raw="John Smith",  r_full_name_raw="John Smith",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
            l_zip_standard="12345-6789",   r_zip_standard="12345",
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is True

    def test_rule_c_different_zip(self, spark):
        df = make_pair(spark,
            l_full_name_raw="John Smith", r_full_name_raw="John Smith",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
            l_zip_standard="12345",       r_zip_standard="99999",
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False

    def test_rule_a_takes_priority_over_b(self, spark):
        # Both rule A and rule B conditions met — rule A should fire first
        df = make_pair(spark,
            l_tax_id="123456789",          r_tax_id="123456789",
            l_email="john@example.com",    r_email="john@example.com",
            l_date_of_birth=date(1980, 5, 15), r_date_of_birth=date(1980, 5, 15),
        )
        result = apply_deterministic_rules(df)
        assert scalar(result, "deterministic_rule") == "rule_a_tax_id"

    def test_no_rule_fires_on_partial_data(self, spark):
        df = make_pair(spark, l_tax_id="111", r_tax_id="222", l_email="a@b.com")
        result = apply_deterministic_rules(df)
        assert scalar(result, "is_deterministic_match") is False


# ═══════════════════════════════════════════════════════════════════════════════
# 4. add_fs_scores — individual field scoring
# ═══════════════════════════════════════════════════════════════════════════════

class TestFSScores:
    # ── tax_id ────────────────────────────────────────────────────────────────
    def test_tax_id_exact_match_scores_agree(self, spark):
        df = add_fs_scores(make_pair(spark, l_tax_id="123456789", r_tax_id="123456789"))
        assert scalar(df, "fs_score_tax_id") == pytest.approx(_LOG_AGREE["tax_id"], rel=1e-6)

    def test_tax_id_transposition_scores_agree(self, spark):
        # One transposed digit → JW >= 0.95 → agree
        df = add_fs_scores(make_pair(spark, l_tax_id="123456789", r_tax_id="123456798"))
        assert scalar(df, "fs_score_tax_id") == pytest.approx(_LOG_AGREE["tax_id"], rel=1e-6)

    def test_tax_id_completely_different_scores_disagree(self, spark):
        df = add_fs_scores(make_pair(spark, l_tax_id="123456789", r_tax_id="987654321"))
        assert scalar(df, "fs_score_tax_id") == pytest.approx(_LOG_DISAGREE["tax_id"], rel=1e-6)

    def test_tax_id_null_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_tax_id=None, r_tax_id="123456789"))
        assert scalar(df, "fs_score_tax_id") is None

    def test_tax_id_empty_string_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_tax_id="", r_tax_id="123456789"))
        assert scalar(df, "fs_score_tax_id") is None

    # ── date_of_birth ─────────────────────────────────────────────────────────
    def test_dob_exact_match_scores_agree(self, spark):
        dob = date(1985, 3, 20)
        df = add_fs_scores(make_pair(spark, l_date_of_birth=dob, r_date_of_birth=dob))
        assert scalar(df, "fs_score_dob") == pytest.approx(_LOG_AGREE["date_of_birth"], rel=1e-6)

    def test_dob_within_365_days_partial(self, spark):
        # Year off by 1 — common mainframe data entry error
        df = add_fs_scores(make_pair(spark,
            l_date_of_birth=date(1985, 3, 20),
            r_date_of_birth=date(1986, 3, 20),
        ))
        expected = _LOG_AGREE["date_of_birth"] * 0.3
        assert scalar(df, "fs_score_dob") == pytest.approx(expected, rel=1e-6)

    def test_dob_more_than_365_days_scores_disagree(self, spark):
        df = add_fs_scores(make_pair(spark,
            l_date_of_birth=date(1985, 3, 20),
            r_date_of_birth=date(1987, 3, 20),
        ))
        assert scalar(df, "fs_score_dob") == pytest.approx(_LOG_DISAGREE["date_of_birth"], rel=1e-6)

    def test_dob_null_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_date_of_birth=None, r_date_of_birth=date(1985, 3, 20)))
        assert scalar(df, "fs_score_dob") is None

    # ── email ─────────────────────────────────────────────────────────────────
    def test_email_case_insensitive_agree(self, spark):
        df = add_fs_scores(make_pair(spark, l_email="John@Example.COM", r_email="john@example.com"))
        assert scalar(df, "fs_score_email") == pytest.approx(_LOG_AGREE["email"], rel=1e-6)

    def test_email_different_disagree(self, spark):
        df = add_fs_scores(make_pair(spark, l_email="john@a.com", r_email="jane@b.com"))
        assert scalar(df, "fs_score_email") == pytest.approx(_LOG_DISAGREE["email"], rel=1e-6)

    def test_email_null_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_email=None, r_email="john@example.com"))
        assert scalar(df, "fs_score_email") is None

    # ── phone ─────────────────────────────────────────────────────────────────
    def test_phone_last7_match_different_area_code(self, spark):
        # Same number, different area code (person moved)
        df = add_fs_scores(make_pair(spark,
            l_phone_mobile="(212) 555-1234",
            r_phone_mobile="(646) 555-1234",
        ))
        assert scalar(df, "fs_score_phone") == pytest.approx(_LOG_AGREE["phone"], rel=1e-6)

    def test_phone_exact_match(self, spark):
        df = add_fs_scores(make_pair(spark,
            l_phone_mobile="2125551234",
            r_phone_mobile="2125551234",
        ))
        assert scalar(df, "fs_score_phone") == pytest.approx(_LOG_AGREE["phone"], rel=1e-6)

    def test_phone_completely_different(self, spark):
        df = add_fs_scores(make_pair(spark,
            l_phone_mobile="2125551234",
            r_phone_mobile="9995559999",
        ))
        assert scalar(df, "fs_score_phone") == pytest.approx(_LOG_DISAGREE["phone"], rel=1e-6)

    def test_phone_cross_type_match_mobile_vs_home(self, spark):
        # l has mobile, r has home — same last 7 digits
        df = add_fs_scores(make_pair(spark,
            l_phone_mobile="2125551234",
            r_phone_home="6465551234",
        ))
        assert scalar(df, "fs_score_phone") == pytest.approx(_LOG_AGREE["phone"], rel=1e-6)

    def test_phone_null_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_phone_mobile=None, r_phone_mobile=None))
        assert scalar(df, "fs_score_phone") is None

    # ── name ──────────────────────────────────────────────────────────────────
    def test_name_identical_agree(self, spark):
        df = add_fs_scores(make_pair(spark, l_full_name_raw="John Smith", r_full_name_raw="John Smith"))
        assert scalar(df, "fs_score_name") == pytest.approx(_LOG_AGREE["name"], rel=1e-6)

    def test_name_soundalike_agree(self, spark):
        # Smith vs Smythe — JW should be >= 0.85
        df = add_fs_scores(make_pair(spark, l_full_name_raw="SMITH JOHN", r_full_name_raw="SMYTHE JOHN"))
        assert scalar(df, "fs_score_name") == pytest.approx(_LOG_AGREE["name"], rel=1e-6)

    def test_name_completely_different_disagree(self, spark):
        df = add_fs_scores(make_pair(spark, l_full_name_raw="John Smith", r_full_name_raw="Xiang Wu"))
        assert scalar(df, "fs_score_name") == pytest.approx(_LOG_DISAGREE["name"], rel=1e-6)

    def test_name_falls_back_to_first_last(self, spark):
        # No full_name_raw — should concatenate first + last
        df = add_fs_scores(make_pair(spark,
            l_first_name="John", l_last_name="Smith",
            r_first_name="John", r_last_name="Smith",
        ))
        assert scalar(df, "fs_score_name") == pytest.approx(_LOG_AGREE["name"], rel=1e-6)

    # ── address ───────────────────────────────────────────────────────────────
    def test_address_identical_agree(self, spark):
        df = add_fs_scores(make_pair(spark,
            l_address_line_1="123 Main St", r_address_line_1="123 Main St",
        ))
        assert scalar(df, "fs_score_address") == pytest.approx(_LOG_AGREE["address"], rel=1e-6)

    def test_address_abbreviation_variant_agree(self, spark):
        # "Street" vs "St" — JW on the full string may be >= 0.80
        df = add_fs_scores(make_pair(spark,
            l_address_line_1="123 Main Street", r_address_line_1="123 Main St",
        ))
        score = scalar(df, "fs_score_address")
        # 123 Main Street vs 123 Main St → JW ~ 0.93 → agree
        assert score == pytest.approx(_LOG_AGREE["address"], rel=1e-6)

    def test_address_null_excluded(self, spark):
        df = add_fs_scores(make_pair(spark, l_address_line_1=None, r_address_line_1="123 Main St"))
        assert scalar(df, "fs_score_address") is None


# ═══════════════════════════════════════════════════════════════════════════════
# 5. fs_normalized + match_tier
# ═══════════════════════════════════════════════════════════════════════════════

class TestNormalizationAndTier:
    def test_all_fields_agree_score_is_1(self, spark):
        dob = date(1980, 5, 15)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="123456789",      r_tax_id="123456789",
            l_full_name_raw="John Smith", r_full_name_raw="John Smith",
            l_date_of_birth=dob,       r_date_of_birth=dob,
            l_email="j@e.com",         r_email="j@e.com",
            l_phone_mobile="2125551234", r_phone_mobile="2125551234",
            l_address_line_1="123 Main St", r_address_line_1="123 Main St",
        ))
        assert scalar(df, "fs_normalized") == pytest.approx(1.0, abs=1e-6)
        assert scalar(df, "match_tier") == "confirmed"

    def test_all_fields_disagree_score_is_0(self, spark):
        df = add_fs_scores(make_pair(spark,
            l_tax_id="111111111",      r_tax_id="999999999",
            l_full_name_raw="John Smith", r_full_name_raw="Xiang Wu",
            l_date_of_birth=date(1980, 1, 1), r_date_of_birth=date(1990, 6, 15),
            l_email="a@a.com",         r_email="z@z.com",
            l_phone_mobile="1111111111", r_phone_mobile="9999999999",
            l_address_line_1="1 Alpha Rd", r_address_line_1="999 Omega Blvd",
        ))
        assert scalar(df, "fs_normalized") == pytest.approx(0.0, abs=1e-6)
        assert scalar(df, "match_tier") == "no_match"

    def test_null_fields_excluded_from_normalization(self, spark):
        # Only tax_id present and agrees — should score 1.0 (only tax_id in denominator)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="123456789", r_tax_id="123456789",
        ))
        assert scalar(df, "fs_normalized") == pytest.approx(1.0, abs=1e-6)
        assert scalar(df, "match_tier") == "confirmed"

    def test_ssn_transposition_still_confirmed(self, spark):
        # Real-world: one digit transposed in SSN, but name + DOB match
        dob = date(1975, 8, 10)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="123456789",      r_tax_id="123456798",   # transposition
            l_full_name_raw="Mary Jones", r_full_name_raw="Mary Jones",
            l_date_of_birth=dob,       r_date_of_birth=dob,
        ))
        # tax_id JW >= 0.95 → agree; name agree; dob agree → should be confirmed
        assert scalar(df, "match_tier") == "confirmed"

    def test_review_tier_borderline(self, spark):
        # Name agrees, DOB off by exactly 1 year (partial credit only) — no other fields.
        # Only 2 fields active: name(agree) + dob(partial).
        # normalized ≈ 0.64 → review tier.
        df = add_fs_scores(make_pair(spark,
            l_full_name_raw="Robert Johnson", r_full_name_raw="Robert Johnson",
            l_date_of_birth=date(1970, 3, 15), r_date_of_birth=date(1971, 3, 15),
        ))
        tier = scalar(df, "match_tier")
        score = scalar(df, "fs_normalized")
        assert tier in ("review", "confirmed"), (
            f"Expected review/confirmed for name-agree+dob-near-miss, got {tier} (score={score:.4f})"
        )

    def test_all_null_fields_score_zero(self, spark):
        df = add_fs_scores(make_pair(spark))  # all fields null
        assert scalar(df, "fs_normalized") == pytest.approx(0.0, abs=1e-6)
        assert scalar(df, "match_tier") == "no_match"

    def test_score_bounded_between_0_and_1(self, spark):
        dob = date(1990, 12, 1)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="999999999",      r_tax_id="123456789",
            l_full_name_raw="Ana Lima", r_full_name_raw="Ana Lima",
            l_date_of_birth=dob,       r_date_of_birth=dob,
            l_email="a@b.com",         r_email="c@d.com",
        ))
        score = scalar(df, "fs_normalized")
        assert 0.0 <= score <= 1.0


# ═══════════════════════════════════════════════════════════════════════════════
# 6. End-to-end realistic scenarios
# ═══════════════════════════════════════════════════════════════════════════════

class TestEndToEndScenarios:
    def test_duplicate_account_same_person(self, spark):
        """Two accounts created at different branches for the same person."""
        dob = date(1955, 7, 4)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="555443333",         r_tax_id="555443333",
            l_full_name_raw="William Davis", r_full_name_raw="William Davis",
            l_date_of_birth=dob,          r_date_of_birth=dob,
            l_email="bill.davis@email.com", r_email="bill.davis@email.com",
        ))
        assert scalar(df, "match_tier") == "confirmed"

    def test_maiden_name_after_marriage(self, spark):
        """Same person, name changed after marriage."""
        dob = date(1988, 2, 14)
        df = add_fs_scores(make_pair(spark,
            l_tax_id="222113344",       r_tax_id="222113344",
            l_full_name_raw="Sarah Brown",  r_full_name_raw="Sarah Wilson",
            l_date_of_birth=dob,        r_date_of_birth=dob,
            l_phone_mobile="3125559876", r_phone_mobile="3125559876",
        ))
        # SSN exact → agree; DOB agree; phone agree → confirmed despite name change
        assert scalar(df, "match_tier") == "confirmed"

    def test_different_people_same_name(self, spark):
        """Two people named John Smith — should NOT match."""
        df = add_fs_scores(make_pair(spark,
            l_full_name_raw="John Smith", r_full_name_raw="John Smith",
            l_date_of_birth=date(1970, 1, 1), r_date_of_birth=date(1985, 6, 30),
            l_tax_id="111223333",         r_tax_id="999887777",
            l_email="jsmith1@a.com",      r_email="jsmith2@b.com",
        ))
        assert scalar(df, "match_tier") == "no_match"

    def test_data_entry_error_ssn_and_dob(self, spark):
        """SSN transposed + DOB year off by 1 — borderline, expect review or confirmed."""
        df = add_fs_scores(make_pair(spark,
            l_tax_id="123456789",       r_tax_id="123456798",   # transposed
            l_full_name_raw="Patricia Moore", r_full_name_raw="Patricia Moore",
            l_date_of_birth=date(1962, 9, 5), r_date_of_birth=date(1963, 9, 5),  # year off
            l_address_line_1="45 Oak Ave",    r_address_line_1="45 Oak Avenue",
        ))
        tier = scalar(df, "match_tier")
        assert tier in ("confirmed", "review"), f"Expected confirmed/review for near-match, got {tier}"

    def test_completely_unrelated_people(self, spark):
        """Records with nothing in common — hard no-match."""
        df = add_fs_scores(make_pair(spark,
            l_tax_id="111111111",       r_tax_id="999999999",
            l_full_name_raw="Alice Zhang", r_full_name_raw="Bob O'Brien",
            l_date_of_birth=date(1992, 4, 1), r_date_of_birth=date(1955, 11, 30),
            l_email="alice@x.com",      r_email="bob@y.com",
            l_phone_mobile="2120000001", r_phone_mobile="7189999999",
            l_address_line_1="1 Elm St", r_address_line_1="9 Pine Rd",
        ))
        assert scalar(df, "match_tier") == "no_match"

    def test_online_and_branch_same_person_no_ssn(self, spark):
        """Online account opened without SSN — matching on email + DOB + name."""
        dob = date(2000, 12, 31)
        df = add_fs_scores(make_pair(spark,
            l_tax_id=None,              r_tax_id=None,
            l_full_name_raw="Taylor Nguyen", r_full_name_raw="Taylor Nguyen",
            l_date_of_birth=dob,        r_date_of_birth=dob,
            l_email="tnguyen@univ.edu", r_email="tnguyen@univ.edu",
        ))
        assert scalar(df, "match_tier") == "confirmed"

    def test_thresholds_are_ordered(self, spark):
        assert REVIEW_THRESHOLD < MATCH_THRESHOLD
        assert REVIEW_THRESHOLD > 0.0
        assert MATCH_THRESHOLD < 1.0
