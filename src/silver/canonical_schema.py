"""
Canonical silver schema for silver_customer_unified.

Every source standardizer must produce a DataFrame that conforms to
CANONICAL_FIELDS exactly — same names, same types, nulls where data
is unavailable.  The UNION in silver_customer_unified enforces this.

Source priority (lower = more authoritative):
    1  signature   — core banking system of record
    2  lpl         — investment/brokerage platform
    3  creditcard  — credit card platform
    4  trust       — trust & fiduciary system

customer_number namespacing:
    SIG_{original_id}
    LPL_{original_id}
    CC_{original_id}
    TRU_{original_id}
Ensures no cross-system collisions in the unified table and downstream.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DateType, TimestampType,
)

SOURCE_PRIORITY: dict[str, int] = {
    "signature":  1,
    "lpl":        2,
    "creditcard": 3,
    "trust":      4,
}

SOURCE_PREFIX: dict[str, str] = {
    "signature":  "SIG",
    "lpl":        "LPL",
    "creditcard": "CC",
    "trust":      "TRU",
}

# ---------------------------------------------------------------------------
# Canonical field list — every source maps to this set
# ---------------------------------------------------------------------------

CANONICAL_SCHEMA = StructType([
    # ── Identity ─────────────────────────────────────────────────────────────
    StructField("customer_number",         StringType(),    False),  # namespaced: {PREFIX}_{id}
    StructField("source_customer_id",      StringType(),    False),  # original ID in source system
    StructField("source_system",           StringType(),    False),  # signature | lpl | creditcard | trust
    StructField("source_priority",         IntegerType(),   False),  # 1=signature … 4=trust

    # ── Name ─────────────────────────────────────────────────────────────────
    StructField("full_name_raw",           StringType(),    True),
    StructField("title",                   StringType(),    True),
    StructField("first_name",              StringType(),    True),
    StructField("middle_name",             StringType(),    True),
    StructField("last_name",               StringType(),    True),
    StructField("last_name_complement",    StringType(),    True),
    StructField("mother_maiden_name",      StringType(),    True),

    # ── Tax / Identity ────────────────────────────────────────────────────────
    StructField("tax_id",                  StringType(),    True),
    StructField("tax_id_type",             StringType(),    True),

    # ── Dates ─────────────────────────────────────────────────────────────────
    StructField("date_of_birth",           DateType(),      True),
    StructField("date_of_death",           DateType(),      True),
    StructField("customer_opening_date",   DateType(),      True),

    # ── Status / Type ─────────────────────────────────────────────────────────
    StructField("customer_status",                   StringType(), True),
    StructField("customer_type",                     StringType(), True),  # P=personal, N=non-personal
    StructField("online_banking_profile_non_customer", StringType(), True),

    # ── Address ───────────────────────────────────────────────────────────────
    StructField("address_line_1",          StringType(),    True),
    StructField("appt_number",             StringType(),    True),
    StructField("city",                    StringType(),    True),
    StructField("state_code",              StringType(),    True),
    StructField("zip_standard",            StringType(),    True),
    StructField("zip_plus4",               StringType(),    True),
    StructField("province_code",           StringType(),    True),
    StructField("postal_code_intl",        StringType(),    True),
    StructField("country_name",            StringType(),    True),
    StructField("country_code_2",          StringType(),    True),
    StructField("country_code_3",          StringType(),    True),

    # ── Contact ───────────────────────────────────────────────────────────────
    StructField("phone_mobile",            StringType(),    True),
    StructField("phone_home",              StringType(),    True),
    StructField("phone_business",          StringType(),    True),
    StructField("email",                   StringType(),    True),

    # ── Internal / Relationship ───────────────────────────────────────────────
    StructField("employee_code",           StringType(),    True),
    StructField("primary_branch",          StringType(),    True),
    StructField("primary_officer",         StringType(),    True),
    StructField("commercial_officer",      StringType(),    True),
    StructField("customer_acquired_bank_code", StringType(), True),
    StructField("industry_code_naics",     StringType(),    True),
    StructField("legal_entity",            StringType(),    True),
    StructField("line_of_business",        StringType(),    True),

    # ── Audit ─────────────────────────────────────────────────────────────────
    StructField("_standardized_at",        TimestampType(), False),
])

CANONICAL_FIELDS = [f.name for f in CANONICAL_SCHEMA.fields]

# Fields used in golden record merging (source priority applied per field)
MERGE_FIELDS = [f for f in CANONICAL_FIELDS if f not in (
    "customer_number", "source_customer_id", "source_system",
    "source_priority", "_standardized_at",
)]
