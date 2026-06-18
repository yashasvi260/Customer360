from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_blocking_keys(df: DataFrame) -> DataFrame:
    """
    Add blocking keys to reduce the candidate pair space before cross-join scoring.
    Multiple keys per record — a pair qualifies if they share ANY blocking key.
    """
    return (
        df
        # Block 1: soundex(last_name) + birth_year — catches name variants + same cohort
        .withColumn(
            "bk_name_dob",
            F.when(
                F.col("last_name").isNotNull() & F.col("date_of_birth").isNotNull(),
                F.concat(
                    F.soundex(F.col("last_name")),
                    F.lit("_"),
                    F.year(F.col("date_of_birth")).cast("string"),
                )
            )
        )
        # Block 2: last 4 of tax_id + state — catches SSN transpositions across state
        .withColumn(
            "bk_ssn4_state",
            F.when(
                F.col("tax_id").isNotNull() & F.col("state_code").isNotNull(),
                F.concat(
                    F.right(F.regexp_replace(F.col("tax_id"), r"[^0-9]", ""), F.lit(4)),
                    F.lit("_"),
                    F.upper(F.col("state_code")),
                )
            )
        )
        # Block 3: normalized email — exact email match
        .withColumn(
            "bk_email",
            F.when(
                F.col("email").isNotNull(),
                F.lower(F.trim(F.col("email")))
            )
        )
        # Block 4: zip5 + first 4 chars of last_name — geo-local name block
        .withColumn(
            "bk_zip_name",
            F.when(
                F.col("zip_standard").isNotNull() & F.col("last_name").isNotNull(),
                F.concat(
                    F.left(F.regexp_replace(F.col("zip_standard"), r"[^0-9]", ""), F.lit(5)),
                    F.lit("_"),
                    F.upper(F.left(F.col("last_name"), F.lit(4))),
                )
            )
        )
    )


def explode_to_block_pairs(df: DataFrame) -> DataFrame:
    """
    Explode each record into (block_key, customer_number) rows.
    Used to self-join and generate candidate pairs within the same block.
    """
    from pyspark.sql.types import ArrayType, StringType, StructType, StructField

    bk_cols = ["bk_name_dob", "bk_ssn4_state", "bk_email", "bk_zip_name"]

    # Stack blocking key columns into rows
    stack_expr = ", ".join(f"'{c}', {c}" for c in bk_cols)
    return (
        df
        .selectExpr(
            "customer_number",
            f"stack({len(bk_cols)}, {stack_expr}) as (bk_type, block_key)",
        )
        .filter(F.col("block_key").isNotNull())
    )
