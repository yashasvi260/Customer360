"""
Unit tests for gold_customer_golden_record logic.

Tests the ranking and field-coalescing logic in isolation (no DLT).
Covers:
  - Source priority ordering (signature wins over lpl/creditcard/trust)
  - Within-source tiebreaking (has_tax_id, completeness, recency)
  - Field coalesce: null on primary filled from next-best source
  - Signature null field filled by lpl, not creditcard or trust
  - All-null field stays null in golden record
  - Single-record cluster (singleton) — still produces a golden record
  - Multi-source cluster where no single record has all fields
  - Trust record must NEVER override a signature field that is non-null
"""

import pytest
from datetime import date, datetime

from pyspark.sql import Row, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, TimestampType,
)

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from src.silver.canonical_schema import MERGE_FIELDS, SOURCE_PRIORITY, CANONICAL_SCHEMA


# ---------------------------------------------------------------------------
# Helpers — build test DataFrames without DLT
# ---------------------------------------------------------------------------

_FIXED_TS = datetime(2024, 1, 1, 0, 0, 0)

def make_unified(spark, rows: list[dict]):
    """Build a silver_customer_unified-shaped DataFrame from dicts.
    Non-nullable fields get safe defaults so Spark schema validation passes.
    """
    defaults = {f.name: None for f in CANONICAL_SCHEMA.fields}
    # Non-nullable fields must not be None
    defaults["customer_number"]    = "UNKNOWN"
    defaults["source_customer_id"] = "UNKNOWN"
    defaults["source_system"]      = "signature"
    defaults["source_priority"]    = 1
    defaults["_standardized_at"]   = _FIXED_TS

    full_rows = []
    for r in rows:
        row = {**defaults, **r}
        # Ensure non-nullables are never None even if caller passes None
        for field in ("customer_number", "source_customer_id", "source_system"):
            if row[field] is None:
                row[field] = "UNKNOWN"
        if row["source_priority"] is None:
            row["source_priority"] = 99
        if row["_standardized_at"] is None:
            row["_standardized_at"] = _FIXED_TS
        full_rows.append(Row(**row))

    return spark.createDataFrame(full_rows, schema=CANONICAL_SCHEMA)


def make_clusters(spark, mapping: dict[str, str]):
    """Build a gold_customer_cluster-shaped DataFrame: {customer_number: cluster_id}."""
    rows = [Row(customer_number=k, cluster_id=v) for k, v in mapping.items()]
    schema = StructType([
        StructField("customer_number", StringType(), False),
        StructField("cluster_id",      StringType(), False),
    ])
    return spark.createDataFrame(rows, schema=schema)


def run_golden_record(spark, unified_rows, cluster_mapping):
    """Run the golden record ranking + coalesce logic and return result DataFrame."""
    unified  = make_unified(spark, unified_rows)
    clusters = make_clusters(spark, cluster_mapping)

    enriched = unified.join(
        clusters.select("customer_number", "cluster_id"),
        on="customer_number", how="inner",
    )

    completeness_score = sum(
        F.when(F.col(f).isNotNull() & (F.col(f).cast("string") != ""), F.lit(1))
         .otherwise(F.lit(0))
        for f in MERGE_FIELDS
    )

    ranked = (
        enriched
        .withColumn("completeness_score", completeness_score)
        .withColumn("has_tax_id",
            F.when(F.col("tax_id").isNotNull() & (F.col("tax_id") != ""), F.lit(1))
             .otherwise(F.lit(0))
        )
        .withColumn(
            "row_rank",
            F.row_number().over(
                Window.partitionBy("cluster_id")
                .orderBy(
                    F.col("source_priority").asc(),
                    F.col("has_tax_id").desc(),
                    F.col("completeness_score").desc(),
                    F.col("customer_opening_date").desc_nulls_last(),
                )
            )
        )
    )

    primary = ranked.filter(F.col("row_rank") == 1)

    priority_window = (
        Window.partitionBy("cluster_id")
        .orderBy(
            F.col("source_priority").asc(),
            F.col("has_tax_id").desc(),
            F.col("completeness_score").desc(),
            F.col("customer_opening_date").desc_nulls_last(),
        )
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    )

    filled = (
        enriched
        .withColumn("completeness_score", completeness_score)
        .withColumn("has_tax_id",
            F.when(F.col("tax_id").isNotNull() & (F.col("tax_id") != ""), F.lit(1))
             .otherwise(F.lit(0))
        )
    )
    for field in MERGE_FIELDS:
        filled = filled.withColumn(
            f"_best_{field}",
            F.first(F.col(field), ignorenulls=True).over(priority_window)
        )

    best_values = (
        filled
        .select("cluster_id", *[F.col(f"_best_{f}").alias(f"best_{f}") for f in MERGE_FIELDS])
        .dropDuplicates(["cluster_id"])
    )

    return (
        primary
        .join(best_values, on="cluster_id", how="left")
        .select(
            F.col("cluster_id").alias("golden_customer_id"),
            F.col("source_system").alias("primary_source_system"),
            F.col("source_priority").alias("primary_source_priority"),
            *[F.coalesce(F.col(f), F.col(f"best_{f}")).alias(f) for f in MERGE_FIELDS],
            F.col("cluster_id"),
        )
    )


def golden_row(df, cluster_id: str) -> Row:
    return df.filter(F.col("cluster_id") == cluster_id).first()


# ═══════════════════════════════════════════════════════════════════════════
# 1. Source priority ordering
# ═══════════════════════════════════════════════════════════════════════════

class TestSourcePriorityOrdering:
    def test_signature_beats_lpl_for_primary(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "first_name": "John"},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "first_name": "Johnny"},
        ], {"SIG_001": "C001", "LPL_001": "C001"})

        row = golden_row(result, "C001")
        assert row["primary_source_system"] == "signature"
        assert row["first_name"] == "John"

    def test_signature_beats_creditcard(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "email": "sig@bank.com"},
            {"customer_number": "CC_001", "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001", "email": "cc@card.com"},
        ], {"SIG_001": "C001", "CC_001": "C001"})

        row = golden_row(result, "C001")
        assert row["email"] == "sig@bank.com"

    def test_signature_beats_trust(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "tax_id": "111223333"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001", "tax_id": "999887777"},
        ], {"SIG_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["tax_id"] == "111223333"

    def test_lpl_beats_creditcard(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "last_name": "Smith"},
            {"customer_number": "CC_001", "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001", "last_name": "Smyth"},
        ], {"LPL_001": "C001", "CC_001": "C001"})

        row = golden_row(result, "C001")
        assert row["last_name"] == "Smith"

    def test_lpl_beats_trust(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "city": "Chicago"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001", "city": "Springfield"},
        ], {"LPL_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["city"] == "Chicago"

    def test_creditcard_beats_trust(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "CC_001", "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001", "zip_standard": "60601"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001", "zip_standard": "99999"},
        ], {"CC_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["zip_standard"] == "60601"

    def test_all_four_sources_signature_wins(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "first_name": "Alice"},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "first_name": "Alicia"},
            {"customer_number": "CC_001",  "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001", "first_name": "Ali"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001", "first_name": "Ally"},
        ], {"SIG_001": "C001", "LPL_001": "C001", "CC_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["primary_source_system"] == "signature"
        assert row["first_name"] == "Alice"


# ═══════════════════════════════════════════════════════════════════════════
# 2. Null field coalescing — lower priority fills what higher priority lacks
# ═══════════════════════════════════════════════════════════════════════════

class TestFieldCoalescing:
    def test_null_on_signature_filled_by_lpl(self, spark):
        """Signature has no email; lpl has it — lpl email should appear in golden."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "first_name": "Bob", "email": None},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001",
             "first_name": "Bob", "email": "bob@invest.com"},
        ], {"SIG_001": "C001", "LPL_001": "C001"})

        row = golden_row(result, "C001")
        assert row["primary_source_system"] == "signature"  # primary is still signature
        assert row["email"] == "bob@invest.com"              # but email filled from lpl

    def test_null_on_signature_filled_by_creditcard_not_trust(self, spark):
        """Signature and lpl both lack phone; creditcard has it; trust also has it.
           creditcard (priority 3) should win over trust (priority 4)."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "phone_mobile": None},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "phone_mobile": None},
            {"customer_number": "CC_001",  "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001", "phone_mobile": "3125559876"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001", "phone_mobile": "7735551234"},
        ], {"SIG_001": "C001", "LPL_001": "C001", "CC_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["phone_mobile"] == "3125559876"  # creditcard, not trust

    def test_trust_never_overrides_signature_non_null_field(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "address_line_1": "100 Signature Blvd"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001",
             "address_line_1": "999 Trust Ave"},
        ], {"SIG_001": "C001", "TRU_001": "C001"})

        row = golden_row(result, "C001")
        assert row["address_line_1"] == "100 Signature Blvd"

    def test_all_sources_null_for_field_stays_null(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "mother_maiden_name": None},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001", "mother_maiden_name": None},
        ], {"SIG_001": "C001", "LPL_001": "C001"})

        row = golden_row(result, "C001")
        assert row["mother_maiden_name"] is None

    def test_multiple_fields_coalesced_independently(self, spark):
        """Each field should be sourced independently — email from lpl, phone from creditcard."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "first_name": "Carol", "email": None, "phone_mobile": None},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001",
             "email": "carol@invest.com", "phone_mobile": None},
            {"customer_number": "CC_001",  "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001",
             "email": None, "phone_mobile": "2125550001"},
        ], {"SIG_001": "C001", "LPL_001": "C001", "CC_001": "C001"})

        row = golden_row(result, "C001")
        assert row["first_name"]   == "Carol"           # from signature
        assert row["email"]        == "carol@invest.com" # from lpl
        assert row["phone_mobile"] == "2125550001"       # from creditcard


# ═══════════════════════════════════════════════════════════════════════════
# 3. Within-source tiebreaking
# ═══════════════════════════════════════════════════════════════════════════

class TestWithinSourceTiebreaking:
    def test_has_tax_id_beats_no_tax_id_same_source(self, spark):
        """Two signature records in same cluster — one has SSN, one doesn't."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "first_name": "Dave", "tax_id": None},
            {"customer_number": "SIG_002", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "002",
             "first_name": "David", "tax_id": "111223333"},
        ], {"SIG_001": "C001", "SIG_002": "C001"})

        row = golden_row(result, "C001")
        assert row["first_name"] == "David"  # SSN-bearing record is primary

    def test_more_complete_record_wins_tiebreak(self, spark):
        """Two lpl records, same source_priority, no tax_id — more complete wins."""
        result = run_golden_record(spark, [
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001",
             "first_name": "Eve", "email": None, "phone_mobile": None},
            {"customer_number": "LPL_002", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "002",
             "first_name": "Eve", "email": "eve@x.com", "phone_mobile": "5551234567"},
        ], {"LPL_001": "C001", "LPL_002": "C001"})

        row = golden_row(result, "C001")
        assert row["email"]        == "eve@x.com"
        assert row["phone_mobile"] == "5551234567"

    def test_more_recent_opening_date_wins_final_tiebreak(self, spark):
        """Two signature records, same completeness — more recent opening date wins."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "first_name": "Frank", "customer_opening_date": date(2010, 1, 1)},
            {"customer_number": "SIG_002", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "002",
             "first_name": "Franklin", "customer_opening_date": date(2020, 6, 15)},
        ], {"SIG_001": "C001", "SIG_002": "C001"})

        row = golden_row(result, "C001")
        assert row["first_name"] == "Franklin"  # more recent


# ═══════════════════════════════════════════════════════════════════════════
# 4. Edge cases
# ═══════════════════════════════════════════════════════════════════════════

class TestEdgeCases:
    def test_singleton_cluster_is_its_own_golden_record(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001",
             "first_name": "Solo", "tax_id": "999887766"},
        ], {"SIG_001": "C001"})

        assert result.count() == 1
        row = golden_row(result, "C001")
        assert row["first_name"] == "Solo"
        assert row["tax_id"]     == "999887766"

    def test_multiple_independent_clusters(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "first_name": "Alpha"},
            {"customer_number": "SIG_002", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "002", "first_name": "Beta"},
        ], {"SIG_001": "C001", "SIG_002": "C002"})

        assert result.count() == 2
        assert golden_row(result, "C001")["first_name"] == "Alpha"
        assert golden_row(result, "C002")["first_name"] == "Beta"

    def test_one_golden_record_per_cluster(self, spark):
        """Cluster of 4 must produce exactly 1 golden record."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001"},
            {"customer_number": "LPL_001", "source_system": "lpl",
             "source_priority": 2, "source_customer_id": "001"},
            {"customer_number": "CC_001",  "source_system": "creditcard",
             "source_priority": 3, "source_customer_id": "001"},
            {"customer_number": "TRU_001", "source_system": "trust",
             "source_priority": 4, "source_customer_id": "001"},
        ], {"SIG_001": "C001", "LPL_001": "C001", "CC_001": "C001", "TRU_001": "C001"})

        assert result.count() == 1

    def test_customer_not_in_cluster_excluded(self, spark):
        """Record with no cluster assignment must not appear in golden output."""
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001", "first_name": "Included"},
            {"customer_number": "SIG_999", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "999", "first_name": "Orphan"},
        ], {"SIG_001": "C001"})  # SIG_999 has no cluster

        assert result.count() == 1
        assert golden_row(result, "C001")["first_name"] == "Included"

    def test_golden_record_has_primary_source_columns(self, spark):
        result = run_golden_record(spark, [
            {"customer_number": "SIG_001", "source_system": "signature",
             "source_priority": 1, "source_customer_id": "001"},
        ], {"SIG_001": "C001"})

        assert "primary_source_system"   in result.columns
        assert "primary_source_priority" in result.columns
        assert "golden_customer_id"      in result.columns
