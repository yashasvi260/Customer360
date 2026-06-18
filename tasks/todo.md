# Customer360 Gold Pipeline — Implementation Plan

## Sources
- `bronze_dev.signature`: cup00301f (c3), cup00401f (c4), cup01201f (c12), cup02701f (c27), ccm000*
- `bronze_dev.lpl`: account, client, account_participant
- `bronze_dev.trust`: edwtrustfis

## Tasks

- [x] Project scaffold
- [x] `silver_customer_unified` — translate EDW SQL to Spark, Julian date conversion, dedupe
- [x] `src/matching/blocking.py` — blocking key generators (name+zip, ssn4+dob, email)
- [x] `src/matching/scoring.py` — Jaro-Winkler name score, field-level weights, composite threshold
- [x] `notebooks/gold/gold_match_pairs.py` — cross-join within blocks, score, filter >= 0.75
- [x] `notebooks/gold/gold_customer_cluster.py` — connected components via iterative label propagation
- [x] `notebooks/gold/gold_golden_record.py` — best-field selection per cluster (recency + completeness)
- [x] `notebooks/gold/gold_dq_metrics.py` — completeness, match rate, cluster size distribution
- [x] `pipeline/customer360_dlt.py` — DLT pipeline wiring all layers

## Multi-source Silver (done — awaiting column mappings for lpl/creditcard/trust)
- [x] `src/silver/canonical_schema.py` — single canonical schema + source priority constants
- [x] `silver_signature_standardized` — signature CUP* join → canonical schema
- [x] `silver_lpl_standardized` — stub, all TODO_* placeholders ready to fill
- [x] `silver_creditcard_standardized` — stub, all TODO_* placeholders ready to fill
- [x] `silver_trust_standardized` — stub, all TODO_* placeholders ready to fill
- [x] `silver_customer_unified` — UNION ALL of 4 sources (was signature-only JOIN)
- [x] `gold_golden_record` — source_priority as first sort key (signature > lpl > cc > trust)

## Review Resolution (in progress)
- [ ] `scoring.py` — add `add_review_reason()` + expose `jw_name_score`
- [ ] `gold_match_pairs.py` — extend profile cols, tag review_reason, split base/final
- [ ] `notebooks/gold/gold_review_auto_resolved.py` — additional signals pass
- [ ] `gold_match_joint` = base confirmed UNION auto_resolved (review queue stays for humans)

## Architecture Decisions
- DLT Materialized Views for silver_unified and all gold tables (matches DAG)
- Blocking before cross-join to avoid O(n²) explosion
- Iterative SQL label propagation for clustering (avoids GraphFrames dependency)
- Golden record: tax_id > email > phone > address priority for field sourcing
- Julian date = days since Jan 1, 4713 BC; convert via: date_add('4713-01-01 BC', julian_days)
  Databricks formula: `to_date(date_add(to_date('1900-01-01'), cast(julian - 2415021 as int)))`
