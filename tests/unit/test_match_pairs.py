"""
Unit tests for notebooks/gold/gold_match_pairs.py

Strategy: the notebook imports `dlt` which is Databricks-only. We stub it out,
then import the module so that the module-level helpers (_build_candidate_pairs,
_score_pairs) and the DLT table filter/union logic are available as plain Python.

Coverage:
  - _build_candidate_pairs: pairs are deduplicated, self-joins excluded, profiles attached
  - _score_pairs: deterministic pairs get sentinel FS scores; non-deterministic get scored
  - gold_scored_pairs filter: only deterministic or >= REVIEW_THRESHOLD rows survive
  - gold_review_queue filter: only review-tier rows in band [REVIEW_THRESHOLD, MATCH_THRESHOLD)
  - gold_match_joint union: deterministic + confirmed + auto-resolved, deduped
"""

import sys
import os
import types
import pytest
from datetime import date

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, DateType,
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

# ---------------------------------------------------------------------------
# Stub out `dlt` before importing the notebook module
# ---------------------------------------------------------------------------
_dlt_stub = types.ModuleType("dlt")
_dlt_stub.table = lambda **kw: (lambda fn: fn)
_dlt_stub.read  = lambda name: None          # overridden per-test
sys.modules.setdefault("dlt", _dlt_stub)

from notebooks.gold.gold_match_pairs import (  # noqa: E402
    _build_candidate_pairs,
    _score_pairs,
    _MATCH_OUTPUT_COLS,
    _REVIEW_OUTPUT_COLS,
)
from src.matching.scoring import MATCH_THRESHOLD, REVIEW_THRESHOLD  # noqa: E402


# ---------------------------------------------------------------------------
# Minimal row factory — only the columns _build_candidate_pairs needs
# ---------------------------------------------------------------------------

_CUSTOMER_SCHEMA = StructType([
    StructField("customer_number",  StringType(), nullable=False),
    StructField("full_name_raw",    StringType(), nullable=True),
    StructField("first_name",       StringType(), nullable=True),
    StructField("last_name",        StringType(), nullable=True),
    StructField("tax_id",           StringType(), nullable=True),
    StructField("date_of_birth",    DateType(),   nullable=True),
    StructField("email",            StringType(), nullable=True),
    StructField("phone_mobile",     StringType(), nullable=True),
    StructField("phone_home",       StringType(), nullable=True),
    StructField("phone_business",   StringType(), nullable=True),
    StructField("address_line_1",   StringType(), nullable=True),
    StructField("state_code",       StringType(), nullable=True),
    StructField("zip_standard",     StringType(), nullable=True),
    StructField("mother_maiden_name", StringType(), nullable=True),
    StructField("primary_branch",   StringType(), nullable=True),
    StructField("primary_officer",  StringType(), nullable=True),
    StructField("legal_entity",     StringType(), nullable=True),
    StructField("line_of_business", StringType(), nullable=True),
])


def _customer_row(**overrides):
    defaults = dict(
        customer_number="C001",
        full_name_raw="John Smith",
        first_name="John",
        last_name="Smith",
        tax_id="123456789",
        date_of_birth=date(1980, 1, 1),
        email="john@example.com",
        phone_mobile="5551234567",
        phone_home=None,
        phone_business=None,
        address_line_1="123 Main St",
        state_code="CA",
        zip_standard="90210",
        mother_maiden_name=None,
        primary_branch=None,
        primary_officer=None,
        legal_entity=None,
        line_of_business=None,
    )
    defaults.update(overrides)
    return Row(**defaults)


def _customers_df(spark, rows):
    return spark.createDataFrame(rows, schema=_CUSTOMER_SCHEMA)


# ===========================================================================
# _build_candidate_pairs
# ===========================================================================

class TestBuildCandidatePairs:
    def test_no_pairs_from_single_customer(self, spark):
        df = _customers_df(spark, [_customer_row(customer_number="C001")])
        result = _build_candidate_pairs(df)
        assert result.count() == 0

    def test_pair_produced_for_two_customers_sharing_block(self, spark):
        rows = [
            _customer_row(customer_number="C001", last_name="Smith", date_of_birth=date(1980, 1, 1)),
            _customer_row(customer_number="C002", last_name="Smith", date_of_birth=date(1980, 1, 1)),
        ]
        result = _build_candidate_pairs(_customers_df(spark, rows))
        assert result.count() == 1

    def test_pair_is_ordered_left_less_than_right(self, spark):
        rows = [
            _customer_row(customer_number="C001"),
            _customer_row(customer_number="C002"),
        ]
        result = _build_candidate_pairs(_customers_df(spark, rows))
        row = result.first()
        assert row["customer_number_l"] < row["customer_number_r"]

    def test_no_self_pairs(self, spark):
        df = _customers_df(spark, [_customer_row(customer_number="C001")])
        result = _build_candidate_pairs(df)
        for row in result.collect():
            assert row["customer_number_l"] != row["customer_number_r"]

    def test_pairs_are_deduplicated_across_blocks(self, spark):
        # Same SSN + email + same name/DOB → multiple blocks, but pair should appear once
        rows = [
            _customer_row(customer_number="C001", tax_id="111223333", email="a@b.com",
                          last_name="Jones", date_of_birth=date(1975, 6, 15), state_code="NY"),
            _customer_row(customer_number="C002", tax_id="111223333", email="a@b.com",
                          last_name="Jones", date_of_birth=date(1975, 6, 15), state_code="NY"),
        ]
        result = _build_candidate_pairs(_customers_df(spark, rows))
        assert result.count() == 1

    def test_profile_columns_attached(self, spark):
        rows = [
            _customer_row(customer_number="C001"),
            _customer_row(customer_number="C002"),
        ]
        result = _build_candidate_pairs(_customers_df(spark, rows))
        cols = result.columns
        assert "l_first_name" in cols
        assert "r_first_name" in cols
        assert "l_tax_id" in cols
        assert "r_tax_id" in cols

    def test_no_pairs_when_no_blocking_keys_match(self, spark):
        # Completely different last name, DOB, email, zip — no shared block
        rows = [
            _customer_row(customer_number="C001", last_name="Smith",  date_of_birth=date(1980, 1, 1),
                          email="smith@a.com", zip_standard="90210", tax_id=None, state_code=None),
            _customer_row(customer_number="C002", last_name="Nguyen", date_of_birth=date(1990, 5, 5),
                          email="ng@b.com",    zip_standard="10001", tax_id=None, state_code=None),
        ]
        result = _build_candidate_pairs(_customers_df(spark, rows))
        assert result.count() == 0


# ===========================================================================
# _score_pairs
# ===========================================================================

_PAIR_SCHEMA = StructType([
    StructField("customer_number_l",    StringType(), nullable=False),
    StructField("customer_number_r",    StringType(), nullable=False),
    StructField("block_key",            StringType(), nullable=True),
    StructField("l_full_name_raw",      StringType(), nullable=True),
    StructField("r_full_name_raw",      StringType(), nullable=True),
    StructField("l_first_name",         StringType(), nullable=True),
    StructField("r_first_name",         StringType(), nullable=True),
    StructField("l_last_name",          StringType(), nullable=True),
    StructField("r_last_name",          StringType(), nullable=True),
    StructField("l_tax_id",             StringType(), nullable=True),
    StructField("r_tax_id",             StringType(), nullable=True),
    StructField("l_date_of_birth",      DateType(),   nullable=True),
    StructField("r_date_of_birth",      DateType(),   nullable=True),
    StructField("l_email",              StringType(), nullable=True),
    StructField("r_email",              StringType(), nullable=True),
    StructField("l_phone_mobile",       StringType(), nullable=True),
    StructField("r_phone_mobile",       StringType(), nullable=True),
    StructField("l_phone_home",         StringType(), nullable=True),
    StructField("r_phone_home",         StringType(), nullable=True),
    StructField("l_phone_business",     StringType(), nullable=True),
    StructField("r_phone_business",     StringType(), nullable=True),
    StructField("l_address_line_1",     StringType(), nullable=True),
    StructField("r_address_line_1",     StringType(), nullable=True),
    StructField("l_state_code",         StringType(), nullable=True),
    StructField("r_state_code",         StringType(), nullable=True),
    StructField("l_zip_standard",       StringType(), nullable=True),
    StructField("r_zip_standard",       StringType(), nullable=True),
    StructField("l_mother_maiden_name", StringType(), nullable=True),
    StructField("r_mother_maiden_name", StringType(), nullable=True),
    StructField("l_primary_branch",     StringType(), nullable=True),
    StructField("r_primary_branch",     StringType(), nullable=True),
    StructField("l_primary_officer",    StringType(), nullable=True),
    StructField("r_primary_officer",    StringType(), nullable=True),
    StructField("l_legal_entity",       StringType(), nullable=True),
    StructField("r_legal_entity",       StringType(), nullable=True),
    StructField("l_line_of_business",   StringType(), nullable=True),
    StructField("r_line_of_business",   StringType(), nullable=True),
])

_PAIR_DEFAULTS = dict(
    customer_number_l="C001", customer_number_r="C002",
    block_key="bk_email_j@ex.com",
    l_full_name_raw="John Smith", r_full_name_raw="John Smith",
    l_first_name="John", r_first_name="John",
    l_last_name="Smith", r_last_name="Smith",
    l_tax_id="123456789", r_tax_id="123456789",
    l_date_of_birth=date(1980, 1, 1), r_date_of_birth=date(1980, 1, 1),
    l_email="j@ex.com", r_email="j@ex.com",
    l_phone_mobile="5551234567", r_phone_mobile="5551234567",
    l_phone_home=None, r_phone_home=None,
    l_phone_business=None, r_phone_business=None,
    l_address_line_1="123 Main St", r_address_line_1="123 Main St",
    l_state_code="CA", r_state_code="CA",
    l_zip_standard="90210", r_zip_standard="90210",
    l_mother_maiden_name=None, r_mother_maiden_name=None,
    l_primary_branch=None, r_primary_branch=None,
    l_primary_officer=None, r_primary_officer=None,
    l_legal_entity=None, r_legal_entity=None,
    l_line_of_business=None, r_line_of_business=None,
)


class TestScorePairs:
    def _pair_row(self, spark, **overrides):
        """Build a minimal candidate-pair row accepted by _score_pairs."""
        vals = {**_PAIR_DEFAULTS, **overrides}
        return spark.createDataFrame([Row(**vals)], schema=_PAIR_SCHEMA)

    def test_deterministic_pair_gets_sentinel_fs_scores(self, spark):
        df = self._pair_row(spark)  # exact SSN → deterministic rule A fires
        result = _score_pairs(df)
        row = result.filter(F.col("match_tier") == "deterministic").first()
        assert row is not None
        assert row["fs_normalized"] == 1.0
        assert row["fs_score_tax_id"] is None

    def test_deterministic_pair_match_tier_is_deterministic(self, spark):
        df = self._pair_row(spark)
        result = _score_pairs(df)
        tiers = {r["match_tier"] for r in result.collect()}
        assert "deterministic" in tiers

    def test_non_deterministic_pair_gets_fs_normalized(self, spark):
        # No shared SSN/email/DOB combo for deterministic rules; only name+address
        df = self._pair_row(
            spark,
            l_tax_id=None, r_tax_id=None,
            l_email=None, r_email=None,
            l_date_of_birth=None, r_date_of_birth=None,
        )
        result = _score_pairs(df)
        row = result.first()
        assert row["fs_normalized"] is not None
        assert row["match_tier"] in ("confirmed", "review", "no_match")

    def test_result_is_union_of_deterministic_and_non_deterministic(self, spark):
        row1 = {**_PAIR_DEFAULTS, "customer_number_l": "C001", "customer_number_r": "C002",
                "l_tax_id": "111223333", "r_tax_id": "111223333",
                "l_email": None, "r_email": None, "l_date_of_birth": None, "r_date_of_birth": None}
        row2 = {**_PAIR_DEFAULTS, "customer_number_l": "C003", "customer_number_r": "C004",
                "l_tax_id": None, "r_tax_id": None,
                "l_email": None, "r_email": None, "l_date_of_birth": None, "r_date_of_birth": None}
        df = spark.createDataFrame([Row(**row1), Row(**row2)], schema=_PAIR_SCHEMA)
        result = _score_pairs(df)
        assert result.count() == 2
        tiers = {r["match_tier"] for r in result.collect()}
        assert "deterministic" in tiers


# ===========================================================================
# gold_scored_pairs filter logic (tested inline — no DLT runtime needed)
# ===========================================================================

class TestScoredPairsFilter:
    def test_deterministic_rows_always_pass_filter(self, spark):
        rows = [Row(match_tier="deterministic", fs_normalized=1.0)]
        df = spark.createDataFrame(rows)
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= REVIEW_THRESHOLD)
        )
        assert result.count() == 1

    def test_confirmed_row_passes_filter(self, spark):
        rows = [Row(match_tier="confirmed", fs_normalized=MATCH_THRESHOLD)]
        df = spark.createDataFrame(rows)
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= REVIEW_THRESHOLD)
        )
        assert result.count() == 1

    def test_review_row_passes_filter(self, spark):
        rows = [Row(match_tier="review", fs_normalized=REVIEW_THRESHOLD)]
        df = spark.createDataFrame(rows)
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= REVIEW_THRESHOLD)
        )
        assert result.count() == 1

    def test_below_review_threshold_dropped(self, spark):
        rows = [Row(match_tier="no_match", fs_normalized=REVIEW_THRESHOLD - 0.01)]
        df = spark.createDataFrame(rows)
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= REVIEW_THRESHOLD)
        )
        assert result.count() == 0


# ===========================================================================
# gold_review_queue filter logic
# ===========================================================================

class TestReviewQueueFilter:
    def _apply_filter(self, spark, rows):
        df = spark.createDataFrame(rows)
        return df.filter(
            (F.col("match_tier") == "review") &
            (F.col("fs_normalized") >= REVIEW_THRESHOLD) &
            (F.col("fs_normalized") <  MATCH_THRESHOLD)
        )

    def test_review_tier_in_band_passes(self, spark):
        mid = (REVIEW_THRESHOLD + MATCH_THRESHOLD) / 2
        rows = [Row(match_tier="review", fs_normalized=mid)]
        assert self._apply_filter(spark, rows).count() == 1

    def test_confirmed_tier_excluded(self, spark):
        rows = [Row(match_tier="confirmed", fs_normalized=MATCH_THRESHOLD + 0.01)]
        assert self._apply_filter(spark, rows).count() == 0

    def test_deterministic_excluded(self, spark):
        rows = [Row(match_tier="deterministic", fs_normalized=1.0)]
        assert self._apply_filter(spark, rows).count() == 0

    def test_exactly_at_match_threshold_excluded(self, spark):
        rows = [Row(match_tier="confirmed", fs_normalized=MATCH_THRESHOLD)]
        assert self._apply_filter(spark, rows).count() == 0

    def test_exactly_at_review_threshold_passes(self, spark):
        rows = [Row(match_tier="review", fs_normalized=REVIEW_THRESHOLD)]
        assert self._apply_filter(spark, rows).count() == 1


# ===========================================================================
# gold_match_joint union logic
# ===========================================================================

_MATCH_JOINT_SCHEMA = StructType([
    StructField("customer_number_l",  StringType(), nullable=False),
    StructField("customer_number_r",  StringType(), nullable=False),
    StructField("match_tier",         StringType(), nullable=True),
    StructField("fs_normalized",      DoubleType(), nullable=True),
    StructField("deterministic_rule", StringType(), nullable=True),
    StructField("fs_score_tax_id",    DoubleType(), nullable=True),
    StructField("fs_score_name",      DoubleType(), nullable=True),
    StructField("fs_score_dob",       DoubleType(), nullable=True),
    StructField("fs_score_email",     DoubleType(), nullable=True),
    StructField("fs_score_phone",     DoubleType(), nullable=True),
    StructField("fs_score_address",   DoubleType(), nullable=True),
    StructField("review_reasons",     StringType(), nullable=True),
    StructField("jw_name_score",      DoubleType(), nullable=True),
])


class TestMatchJointUnion:
    def _df(self, spark, rows):
        return spark.createDataFrame(
            [Row(customer_number_l=l, customer_number_r=r,
                 match_tier=tier, fs_normalized=score,
                 deterministic_rule=None,
                 fs_score_tax_id=None, fs_score_name=None, fs_score_dob=None,
                 fs_score_email=None, fs_score_phone=None, fs_score_address=None,
                 review_reasons=None, jw_name_score=None)
             for l, r, tier, score in rows],
            schema=_MATCH_JOINT_SCHEMA,
        )

    def test_confirmed_included(self, spark):
        df = self._df(spark, [("C001", "C002", "confirmed", MATCH_THRESHOLD)])
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= MATCH_THRESHOLD)
        )
        assert result.count() == 1

    def test_review_excluded_from_base_confirmed(self, spark):
        df = self._df(spark, [("C001", "C002", "review", REVIEW_THRESHOLD)])
        result = df.filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= MATCH_THRESHOLD)
        )
        assert result.count() == 0

    def test_auto_resolved_unioned_in(self, spark):
        base = self._df(spark, [("C001", "C002", "confirmed", MATCH_THRESHOLD)]).filter(
            (F.col("match_tier") == "deterministic") |
            (F.col("fs_normalized") >= MATCH_THRESHOLD)
        )
        auto = self._df(spark, [("C003", "C004", "review", REVIEW_THRESHOLD)])
        result = base.unionByName(auto, allowMissingColumns=True) \
                     .dropDuplicates(["customer_number_l", "customer_number_r"])
        assert result.count() == 2

    def test_dedup_removes_duplicate_pair(self, spark):
        df = self._df(spark, [
            ("C001", "C002", "confirmed", MATCH_THRESHOLD),
            ("C001", "C002", "review",    REVIEW_THRESHOLD),
        ]).dropDuplicates(["customer_number_l", "customer_number_r"])
        assert df.count() == 1
