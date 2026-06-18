# Databricks notebook source
# MAGIC %md
# MAGIC ## Customer360 — DLT Pipeline Entry Point
# MAGIC
# MAGIC Import all table definitions in dependency order.
# MAGIC Attach this notebook as the single pipeline source in the DLT UI.
# MAGIC
# MAGIC Pipeline settings (set in DLT UI or pipeline JSON):
# MAGIC   pipeline.catalog = customer360
# MAGIC   pipeline.target   = gold

# COMMAND ----------

# Order matters: upstream tables must be imported before downstream ones.

import sys
sys.path.insert(0, "/Workspace/Repos/customer360")

# Silver — source standardizers must come before the unified UNION
import notebooks.silver.silver_signature_standardized   # noqa: F401
import notebooks.silver.silver_lpl_standardized         # noqa: F401
import notebooks.silver.silver_creditcard_standardized  # noqa: F401
import notebooks.silver.silver_trust_standardized       # noqa: F401
import notebooks.silver.silver_customer_unified         # noqa: F401

# Gold — DLT resolves execution order from dlt.read() DAG, not import order.
#   DAG: scored_pairs → review_queue → auto_resolved → match_joint → cluster → golden → dq
import notebooks.gold.gold_match_pairs            # noqa: F401  (defines scored_pairs, review_queue, match_joint)
import notebooks.gold.gold_review_auto_resolved   # noqa: F401  (consumes review_queue, feeds match_joint)
import notebooks.gold.gold_customer_cluster       # noqa: F401  (consumes match_joint)
import notebooks.gold.gold_golden_record          # noqa: F401
import notebooks.gold.gold_dq_metrics             # noqa: F401
