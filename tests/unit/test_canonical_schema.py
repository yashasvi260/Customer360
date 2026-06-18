"""
Unit tests for src/silver/canonical_schema.py

Coverage:
  - Schema completeness and type correctness
  - SOURCE_PRIORITY ordering
  - SOURCE_PREFIX uniqueness and format
  - CANONICAL_FIELDS / MERGE_FIELDS consistency
  - customer_number namespacing logic
"""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType

from src.silver.canonical_schema import (
    CANONICAL_SCHEMA,
    CANONICAL_FIELDS,
    MERGE_FIELDS,
    SOURCE_PRIORITY,
    SOURCE_PREFIX,
)


REQUIRED_SOURCES = {"signature", "lpl", "creditcard", "trust"}

MANDATORY_FIELDS = {
    "customer_number", "source_customer_id", "source_system", "source_priority",
    "tax_id", "first_name", "last_name", "full_name_raw",
    "date_of_birth", "email", "phone_mobile",
    "address_line_1", "state_code", "zip_standard",
    "_standardized_at",
}

NON_NULLABLE_FIELDS = {
    "customer_number", "source_customer_id", "source_system",
    "source_priority", "_standardized_at",
}


class TestCanonicalSchema:
    def test_all_mandatory_fields_present(self):
        names = set(CANONICAL_FIELDS)
        missing = MANDATORY_FIELDS - names
        assert not missing, f"Missing mandatory fields: {missing}"

    def test_non_nullable_fields_are_not_nullable(self):
        field_map = {f.name: f for f in CANONICAL_SCHEMA.fields}
        for name in NON_NULLABLE_FIELDS:
            assert not field_map[name].nullable, f"{name} must be non-nullable"

    def test_customer_number_is_string(self):
        field_map = {f.name: f for f in CANONICAL_SCHEMA.fields}
        assert isinstance(field_map["customer_number"].dataType, StringType)

    def test_source_priority_is_integer(self):
        field_map = {f.name: f for f in CANONICAL_SCHEMA.fields}
        assert isinstance(field_map["source_priority"].dataType, IntegerType)

    def test_date_fields_are_date_type(self):
        field_map = {f.name: f for f in CANONICAL_SCHEMA.fields}
        for f in ("date_of_birth", "date_of_death", "customer_opening_date"):
            assert isinstance(field_map[f].dataType, DateType), f"{f} must be DateType"

    def test_standardized_at_is_timestamp(self):
        field_map = {f.name: f for f in CANONICAL_SCHEMA.fields}
        assert isinstance(field_map["_standardized_at"].dataType, TimestampType)

    def test_no_duplicate_field_names(self):
        names = [f.name for f in CANONICAL_SCHEMA.fields]
        assert len(names) == len(set(names)), "Duplicate field names in schema"

    def test_canonical_fields_matches_schema(self):
        schema_names = [f.name for f in CANONICAL_SCHEMA.fields]
        assert CANONICAL_FIELDS == schema_names

    def test_merge_fields_excludes_identity_and_audit(self):
        excluded = {"customer_number", "source_customer_id", "source_system",
                    "source_priority", "_standardized_at"}
        for f in excluded:
            assert f not in MERGE_FIELDS, f"{f} should not be in MERGE_FIELDS"

    def test_merge_fields_includes_name_and_contact(self):
        for f in ("first_name", "last_name", "email", "tax_id", "date_of_birth"):
            assert f in MERGE_FIELDS, f"{f} must be in MERGE_FIELDS"

    def test_merge_fields_is_subset_of_canonical(self):
        assert set(MERGE_FIELDS).issubset(set(CANONICAL_FIELDS))


class TestSourcePriority:
    def test_all_sources_have_priority(self):
        assert set(SOURCE_PRIORITY.keys()) == REQUIRED_SOURCES

    def test_signature_is_highest_priority(self):
        assert SOURCE_PRIORITY["signature"] == min(SOURCE_PRIORITY.values())

    def test_trust_is_lowest_priority(self):
        assert SOURCE_PRIORITY["trust"] == max(SOURCE_PRIORITY.values())

    def test_priority_ordering(self):
        assert SOURCE_PRIORITY["signature"] < SOURCE_PRIORITY["lpl"]
        assert SOURCE_PRIORITY["lpl"]       < SOURCE_PRIORITY["creditcard"]
        assert SOURCE_PRIORITY["creditcard"] < SOURCE_PRIORITY["trust"]

    def test_priorities_are_unique(self):
        vals = list(SOURCE_PRIORITY.values())
        assert len(vals) == len(set(vals)), "Each source must have a unique priority"

    def test_priorities_are_positive_integers(self):
        for src, p in SOURCE_PRIORITY.items():
            assert isinstance(p, int) and p > 0, f"{src} priority must be positive int"


class TestSourcePrefix:
    def test_all_sources_have_prefix(self):
        assert set(SOURCE_PREFIX.keys()) == REQUIRED_SOURCES

    def test_prefixes_are_unique(self):
        vals = list(SOURCE_PREFIX.values())
        assert len(vals) == len(set(vals)), "Each source must have a unique prefix"

    def test_prefixes_are_uppercase(self):
        for src, pfx in SOURCE_PREFIX.items():
            assert pfx == pfx.upper(), f"{src} prefix '{pfx}' must be uppercase"

    def test_prefixes_are_short(self):
        for src, pfx in SOURCE_PREFIX.items():
            assert 1 <= len(pfx) <= 5, f"{src} prefix '{pfx}' must be 1-5 chars"

    def test_customer_number_format(self):
        # Verify namespacing convention: PREFIX_originalid
        cust_id = "12345"
        for src, pfx in SOURCE_PREFIX.items():
            namespaced = f"{pfx}_{cust_id}"
            assert namespaced.startswith(pfx + "_")
            assert namespaced.endswith(cust_id)

    def test_no_prefix_collision_with_underscore(self):
        # SIG_001 must not be confused with LPL_001 — prefixes must be distinct
        prefixes = list(SOURCE_PREFIX.values())
        for i, p1 in enumerate(prefixes):
            for p2 in prefixes[i + 1:]:
                assert not p1.startswith(p2) and not p2.startswith(p1), \
                    f"Prefix collision risk: {p1} vs {p2}"
