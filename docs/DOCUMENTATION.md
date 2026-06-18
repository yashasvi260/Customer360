# Customer360 — Technical Design Documentation

## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Architecture Overview](#2-architecture-overview)
3. [Medallion Architecture](#3-medallion-architecture)
4. [Multi-Source Ingestion Strategy](#4-multi-source-ingestion-strategy)
5. [Entity Resolution — Why It Is Hard](#5-entity-resolution--why-it-is-hard)
6. [Blocking Strategy — Solving the O(n²) Problem](#6-blocking-strategy--solving-the-on-problem)
7. [String Similarity — Why Jaro-Winkler](#7-string-similarity--why-jaro-winkler)
8. [Deterministic Rules — The Fast Path](#8-deterministic-rules--the-fast-path)
9. [Fellegi-Sunter Probabilistic Scoring — The Rigorous Path](#9-fellegi-sunter-probabilistic-scoring--the-rigorous-path)
10. [Review Queue and Auto-Resolution](#10-review-queue-and-auto-resolution)
11. [Connected Components Clustering](#11-connected-components-clustering)
12. [Golden Record — Source Authority and Field Coalescing](#12-golden-record--source-authority-and-field-coalescing)
13. [Data Quality Metrics](#13-data-quality-metrics)
14. [Why This Solution Is Tight](#14-why-this-solution-is-tight)
15. [Known Limitations and Future Work](#15-known-limitations-and-future-work)

---

## 1. Problem Statement

A financial services firm stores customer data across four independent operational systems:

| System | Domain | Example Records |
|---|---|---|
| **Signature** | Core banking / brokerage | Accounts, client profiles, DOB, SSN |
| **LPL** | Investment advisory | Advisor-linked accounts, client details |
| **Credit Card** | Card products | Cardholder names, billing addresses |
| **Trust** | Trust & estate | Beneficiaries, grantors, trustees |

Each system assigns its own customer identifier. The same person — say, Jane Smith, SSN 123-45-6789 — may exist in all four systems under four different IDs with slightly different name spellings, stale addresses, and missing fields. There is no shared golden key.

**The business problem:** You cannot serve a customer holistically, detect fraud across products, calculate relationship revenue, or satisfy KYC/AML obligations if you cannot answer the question: *"Are these four records the same person?"*

**The data problem:** You cannot simply join on name or SSN because:
- Names have typos, nicknames, maiden names, Jr/Sr suffixes
- SSNs are sometimes missing, partially redacted, or transposed
- DOBs have data-entry errors (day/month swap, off-by-one year)
- Addresses change; emails change; phone area codes change
- Some records have rich data; others have only a name and a date

Customer360 solves this by building a **deterministic + probabilistic entity resolution pipeline** that produces a single, source-authoritative golden record per customer across all systems.

---

## 2. Architecture Overview

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│  Signature  │  │    LPL      │  │ Credit Card │  │    Trust    │
│  (CUP*)     │  │  (account,  │  │  (bronze)   │  │ (edwtrustfis│
│             │  │   client)   │  │             │  │ )           │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │                │
       ▼                ▼                ▼                ▼
┌──────────────────────────────────────────────────────────────────┐
│                     BRONZE LAYER                                 │
│          Raw ingestion, no transformation, append-only           │
└──────────────────────────────────────────────────────────────────┘
       │                │                │                │
       ▼                ▼                ▼                ▼
┌──────────────────────────────────────────────────────────────────┐
│                     SILVER LAYER                                 │
│  Per-source standardization → 40-column canonical schema         │
│  UNION ALL → silver_customer_unified                             │
└──────────────────────────────────────────────────────────────────┘
                              │
                              │
                              ▼
                   ┌─────────────────────┐
                   │  gold_scored_pairs  │  blocking + FS scoring (runs once)
                   └────────┬────────────┘
                ┌───────────┴───────────┐
                ▼                       ▼
     ┌──────────────────┐    ┌──────────────────────┐
     │ gold_review_queue│    │ confirmed pairs       │
     └────────┬─────────┘    │ (deterministic + FS   │
              │              │  >= 0.75)              │
              ▼              └──────────┬─────────────┘
    ┌──────────────────────┐            │
    │ gold_review_         │            │
    │ auto_resolved        │────────────┘
    └──────────────────────┘            │
                                        ▼
                             ┌─────────────────┐
                             │ gold_match_joint │  confirmed + auto-resolved matches
                             └────────┬────────┘
                    ▼
           ┌─────────────────┐
           │ gold_customer_  │  connected components → cluster_id
           │ cluster         │
           └────────┬────────┘
                    ▼
           ┌─────────────────┐
           │ gold_customer_  │  one row per cluster, best fields
           │ golden_record   │
           └─────────────────┘
```

---

## 3. Medallion Architecture

The pipeline follows the Databricks **Medallion Architecture** (Bronze → Silver → Gold), implemented entirely as **Delta Live Tables (DLT)**. Each layer has a distinct contract.

### Bronze — Raw, Immutable

- Data lands exactly as extracted from source systems
- No type casting, no normalization, no filtering
- Schema-on-read; nulls and malformed values are preserved
- Append-only; historical state is always recoverable
- If a downstream transformation turns out to be wrong, Bronze is the source of truth for replay

### Silver — Standardized, Unified

Every source is transformed to a single 40-column canonical schema (`CANONICAL_SCHEMA`). This is the most critical design decision in the pipeline:

**Why a canonical schema?** Without it, entity resolution must handle four different column names, date formats, phone formats, and naming conventions simultaneously. Every downstream join, comparison, and coalesce would need source-specific branches. A canonical schema means the matching logic is written once and works across all sources.

**Key transformations per source:**
- **Signature:** Julian date → Gregorian (`date_add('1900-01-01', julian - 2415021)`); CUP table JOIN to assemble full profile; `customer_number = SIG_{CUNBR}`
- **LPL:** Client + account join; customer_number namespaced `LPL_{id}`
- **Credit Card:** customer_number namespaced `CC_{id}`
- **Trust:** customer_number namespaced `TRU_{id}`

**Namespacing** (`SIG_`, `LPL_`, `CC_`, `TRU_`) is non-negotiable. Without it, customer ID `1001` from Signature and customer ID `1001` from LPL would collide in the unified table and produce false matches.

### Gold — Resolved, Authoritative

Entity resolution output: match pairs → clusters → golden records. The Gold layer is the only layer that downstream analytics, CRM, and compliance systems should query.

---

## 4. Multi-Source Ingestion Strategy

`silver_customer_unified` is a `UNION ALL` of all four standardized sources, not a JOIN. This is intentional:

- A JOIN would require a pre-existing common key — which is exactly what we are trying to discover
- UNION ALL preserves every record independently; the matching layer then determines which records represent the same person
- Records that are genuinely unique to one source (no match anywhere else) will appear as singleton clusters in Gold — they still get a golden record, just sourced entirely from that one system

---

## 5. Entity Resolution — Why It Is Hard

Entity resolution (also called record linkage or deduplication) is NP-hard in the general case. The specific challenges here are:

| Challenge | Example | Why it breaks naive matching |
|---|---|---|
| Name variation | "Robert" vs "Bob", "O'Brien" vs "OBrien" | Exact string match fails |
| Transposition errors | SSN 123456789 vs 132456789 | Digit-swap is common data-entry error |
| DOB off-by-one | 1965-03-15 vs 1965-05-13 | Day/month swap during manual entry |
| Stale data | Address from 2010 vs current address | Both records are correct at their point in time |
| Partial data | Trust record has no SSN | Can't require all fields to match |
| Name change | Maiden name vs married name | Legitimate mismatch, same person |
| Shared identifiers | Family members sharing an address or phone | Creates false positives |
| Scale | Millions of records | O(n²) naive comparison is infeasible |

No single signal is sufficient. The solution must **combine multiple signals** and **tolerate partial data** while remaining resistant to false positives (incorrectly merging two different people is worse than missing a match).

---

## 6. Blocking Strategy — Solving the O(n²) Problem

With 10 million customer records, naive pairwise comparison is 50 trillion pairs — computationally impossible. **Blocking** reduces the candidate set by only comparing records that share at least one blocking key.

We use four independent blocking keys:

| Key | Construction | Rationale |
|---|---|---|
| `bk_name_dob` | `soundex(last_name) + dob_year` | Catches name variants (Robert/Bob share Soundex R163) while DOB year anchors the comparison |
| `bk_ssn4_state` | `last4_ssn + state_code` | SSN last 4 digits rarely change; state reduces collision across common last-4 values like "1234" |
| `bk_email` | `lowercase(email)` | Email is highly discriminating; even a prefix match on email domain narrows significantly |
| `bk_zip_name` | `zip5 + first4_lastname` | Catches local address variants; "SMIT" catches Smith/Smithe/Smithson |

**Why multiple blocking keys?** Each blocking key has **recall but not precision** — it casts a wide net. A record pair only needs to share ONE blocking key to be compared. This means:
- If two records have the same SSN last-4 but different states (two different people), `bk_ssn4_state` won't create a candidate pair
- If two records have the same email but different states, `bk_email` still catches them
- The union of all four blocking keys maximizes recall (we don't miss true matches) while each individual key provides precision (we don't compare records with no shared signal at all)

**Blocking key coverage is the recall ceiling** — any true match that shares none of the four blocking keys will never be scored. The four keys were chosen to cover the most common match pathways (name+dob, SSN, email, zip+name) in financial customer data.

---

## 7. String Similarity — Why Jaro-Winkler

### Why not exact string match?

"Robert Smith" and "Bob Smith" are different strings. "O'Brien" and "OBrien" are different strings. Exact match has near-zero recall on names.

### Why not Levenshtein (edit distance)?

Levenshtein counts the minimum number of insertions, deletions, and substitutions to transform one string into another. It works well for short strings but has a critical flaw for names: **it does not weight the beginning of the string**. For names, a mismatch at the start is far more significant than a mismatch at the end:
- "Smtih" vs "Smith" — transposition near end, clearly the same name
- "Jones" vs "Bones" — mismatch at start, different name

Levenshtein gives both the same distance of 1.

### Why Jaro?

The Jaro similarity metric was designed specifically for short strings like names. It counts matching characters (within a window of `floor(max_len/2) - 1`) and transpositions. It produces a score between 0 and 1. Key property: **characters near the start carry more natural weight** because Jaro considers character order.

### Why Jaro-Winkler?

Jaro-Winkler extends Jaro with a **prefix bonus**: if the first `p` characters match (up to 4), the score is boosted by `p × scaling_factor × (1 - jaro_score)`. Default scaling factor is 0.1.

This is the right choice for customer names because:
1. **First names and last names share common prefixes** among people who are the same person (Robert/Roberto, Ann/Anne, Mac/Mack)
2. **Typos are overwhelmingly more common at the end of a word** than at the start — people type the beginning correctly and rush or fatigue toward the end
3. **Jaro-Winkler is the standard in record linkage literature** for personal name comparison (used by the U.S. Census Bureau, academic entity resolution systems, and commercial MDM products)

### Why pure Python, no external library?

Databricks UDFs can use standard library code without installing packages. Spark-distributed UDFs (`@udf`) must be serializable. Using `jellyfish` or `textdistance` would require wheel installation on every cluster node. The pure Python implementation:
- Zero dependency risk
- No version conflicts
- Works on any Databricks runtime
- Passes Spark serialization without issue

### Where Jaro-Winkler is used

- **Name scoring in Fellegi-Sunter:** `jw_name_score = jaro_winkler(best_name_l, best_name_r)` — best name is `full_name_raw` if present, else `last_name + " " + first_name`
- **Deterministic Rule C:** JW ≥ 0.92 on name + exact DOB + zip5 match = confirmed match without SSN
- **Auto-resolution AR-3:** JW ≥ 0.70 on name as supporting signal for legal entity + LOB match

---

## 8. Deterministic Rules — The Fast Path

Before any probabilistic scoring, three deterministic rules are evaluated. If a pair matches ANY rule, it is immediately confirmed as a match with `match_tier = "confirmed"`. This is efficient (no scoring overhead) and produces highly explainable results.

### Rule A — Tax ID Exact Match

```python
# Normalized: strip all non-alphanumeric, compare
normalize(tax_id_l) == normalize(tax_id_r)  AND  len(normalized) >= 4
```

**Why:** Social Security Numbers are unique to individuals by design. An exact SSN match (after stripping hyphens/spaces) is definitive. The length guard prevents empty-string collisions.

**Why not require exact format?** SSNs are stored as `123-45-6789`, `123456789`, `XXX-45-6789` (partially masked), or integer. Normalizing to digits-only makes the rule format-agnostic.

**Why not use SSN alone without normalization?** Transpositions (123456789 vs 132456789) happen. Rule A catches exact matches; the Fellegi-Sunter model handles near-miss SSNs via `jw_score(digits_only) >= 0.95`.

### Rule B — Email + DOB Exact Match

```python
lower(email_l) == lower(email_r)  AND  dob_l == dob_r
```

**Why two fields?** Email alone is not sufficient — family members can share an email address (a parent managing a child's account). Adding exact DOB makes the combination far more discriminating: two different people sharing both the same email AND the same date of birth is essentially impossible.

**Why case-insensitive email?** Email addresses are case-insensitive by RFC 5321 standard. `Bob@Gmail.com` and `bob@gmail.com` are the same mailbox.

### Rule C — Full Name JW + DOB + Zip

```python
jaro_winkler(name_l, name_r) >= 0.92  AND  dob_l == dob_r  AND  zip5_l == zip5_r
```

**Why:** Catches same-person records that lack SSN on one or both sides. The combination of high-confidence name match (0.92 threshold is tight — "Robert Smith" vs "Bob Smith" scores ~0.85, not enough; "Robert Smith" vs "Robrt Smith" scores ~0.96, enough), exact DOB, and same zip code has extremely low false positive probability.

**Why zip and not city or state?** Zip5 is more granular than state (less false positive risk) and more stable than address line (people move within a zip code more often than across zip codes).

---

## 9. Fellegi-Sunter Probabilistic Scoring — The Rigorous Path

For pairs that don't meet a deterministic rule, we apply the **Fellegi-Sunter (FS) model**, the foundational mathematical framework for probabilistic record linkage (published 1969, still the industry standard).

### The Core Idea

For each comparison field, we ask two questions:
1. **If these two records ARE the same person (M = Match):** how likely is it that we would observe the actual comparison outcome (agree/disagree)?  → This is `m_i` (the m-probability)
2. **If these two records ARE different people (U = Non-match):** how likely is it that we would observe the same comparison outcome by chance?  → This is `u_i` (the u-probability)

The **log-likelihood weight** for field `i` is:

```
w_i = log(m_i / u_i)   if the field agrees
w_i = log((1 - m_i) / (1 - u_i))   if the field disagrees
```

The **composite score** is the sum of all field weights, normalized to [0, 1].

### Why Log-Likelihood, Not a Simple Sum of Binary Scores?

A naive approach might award 1 point for each matching field and divide by total fields. This fails because fields have vastly different **discriminating power**:

- **Tax ID:** If two records share an SSN, the probability that they are different people is approximately 1 in 330 million (one SSN per person in the US). This is incredibly strong evidence.
- **First name:** "James" appears in roughly 3.3% of the US population. Agreement on first name alone is weak evidence.
- **Zip code:** ~30,000 zip codes; agreement has probability ~1/30,000. Stronger than first name alone, far weaker than SSN.

The FS log-likelihood weight captures this discriminating power directly. A tax_id match gets a weight of ~+18 (log(0.95 / 1e-8)); a first name agreement gets a weight of ~+3 (log(0.90 / 0.05)). These are not arbitrary — they reflect the actual probability distributions.

### Our Field Parameters

| Field | m (agree\|match) | u (agree\|non-match) | Interpretation |
|---|---|---|---|
| `tax_id` | 0.95 | 1e-8 | 95% of true matches share SSN; only 1-in-100M non-matches share SSN |
| `name` | 0.90 | 5e-3 | 90% of matches have close names; 0.5% of non-matches score ≥ JW threshold |
| `date_of_birth` | 0.90 | 3e-5 | 90% of matches share DOB; DOB has ~365×80 = 29,200 possible values, u ≈ 1/29200 |
| `email` | 0.85 | 1e-6 | 85% of matches share email (some records lack it); near-zero random collision |
| `phone` | 0.80 | 1e-4 | Phone numbers reuse more (area code changes, shared family phones) |
| `address` | 0.70 | 1e-2 | Addresses change; 1% chance of same address being different people (apartment buildings) |

**Why m < 1.0?** True matches don't always agree on every field. A person may have updated their email in one system but not another. m reflects this real-world incompleteness.

**Why is tax_id u so low (1e-8)?** The US has ~330 million SSNs in circulation. The probability that two randomly chosen, different people share an SSN is approximately 3/330,000,000 ≈ 1e-8. This is not a guess — it is a mathematical floor.

### DOB Near-Miss Partial Credit

```python
# Exact DOB match → full agree weight
# DOB within 365 days → 0.3 × agree weight (near-miss partial credit)
# Otherwise → full disagree weight
```

**Why:** Day/month transpositions (entering 03/15 as 15/03) are the most common DOB error. A one-year window catches these and also off-by-one-year errors (common when a record was created near a birthday). The 0.3 coefficient keeps this as a supporting signal, not a confirming one — a near-miss DOB alone cannot make two records a confirmed match, but it reduces the penalty for a likely data-entry error.

### Phone Matching — Last 7 Digits

```python
# Match if last 7 digits of any phone field agree
# Checks: phone_mobile_l vs phone_mobile_r, phone_home_l vs phone_home_r, cross-types
```

**Why last 7 digits?** US area codes have been split many times due to number exhaustion (the 312 Chicago area code spawned 773, 630, 847, etc.). A customer's area code in the Signature system may be stale while LPL has the current one. The 7-digit local number almost never changes when an area code split happens. This makes the match more robust to area code staleness while still being highly discriminating (10^7 = 10 million possible 7-digit numbers).

### Normalization — Fair Comparison Across Sparse Records

```python
# Score = sum(weights for non-null fields) / sum(max_possible for non-null fields)
```

A record with only name and DOB (missing SSN, email, phone, address) should not be penalized for missing data — the missing fields simply don't contribute to the score. Normalization ensures that two records with rich data and two records with sparse data both score on the same 0–1 scale relative to what is available.

### Thresholds

| Tier | Score | Action |
|---|---|---|
| Confirmed match | ≥ 0.75 | Automatically joined into same cluster |
| Review queue | 0.55 – 0.75 | Sent to auto-resolution; human review if unresolved |
| No match | < 0.55 | Records treated as distinct individuals |

The 0.75 confirmed threshold was set conservatively — false merges (incorrectly combining two people) are much more damaging in financial services than false separations (missing a match). A false merge creates compliance risk, incorrect account aggregation, and privacy violations.

---

## 10. Review Queue and Auto-Resolution

Pairs scoring in the 0.55–0.75 range are borderline — too strong to discard, too weak to auto-confirm. These go to `gold_review_queue` with a `review_reasons` tag explaining which signals are ambiguous.

### Intermediate Table: gold_scored_pairs

Blocking and FS scoring are expensive operations. Rather than compute candidate pairs twice (once for `gold_review_queue` and once for `gold_match_joint`), all scoring runs exactly once in the intermediate DLT table `gold_scored_pairs`. This table holds every candidate pair at or above `REVIEW_THRESHOLD`, with all FS scores and `review_reasons` populated. `gold_review_queue` and `gold_match_joint` are pure filters on top of it — no re-derivation of pairs.

### Review Reasons

| Tag | Meaning |
|---|---|
| `missing_tax_id` | Neither record has an SSN — the strongest signal is absent |
| `dob_near_miss` | DOBs are close but not exact — possible transposition error |
| `name_variant` | Name score 0.75–0.92 — nickname or spelling variant |
| `name_missing` | One or both records have no name at all |
| `email_mismatch` | Emails present but different — could be stale or family member |
| `phone_mismatch` | Phones present but different last-7 |
| `low_data_confidence` | Fewer than 3 non-null scoring fields — insufficient data to decide |

### Auto-Resolution Rules

Before human review, three additional signals are checked:

**AR-1 — Mother's Maiden Name:**
```
mother_maiden_name_l == mother_maiden_name_r  (both non-null)
```
Mother's maiden name is a high-entropy field (thousands of possible values). Agreement is very strong evidence of the same person. It is not used in the main FS score because most records don't have it — but when present, it resolves borderline cases definitively.

**AR-2 — Shared Advisor Context:**
```
primary_branch_l == primary_branch_r
AND primary_officer_l == primary_officer_r
AND "dob_near_miss" in review_reasons
```
Two records sharing the same branch and relationship manager, combined with a DOB near-miss, are almost certainly the same person — the near-miss DOB was likely a data-entry error at account opening. The branch+officer combination provides the institutional context that confirms it.

**AR-3 — Legal Entity + Line of Business + Name:**
```
legal_entity_l == legal_entity_r  (non-trivial, non-null)
AND line_of_business_l == line_of_business_r
AND jw_name_score >= 0.70
```
For trust and corporate accounts where individuals operate under entity names, a shared legal entity within the same business line combined with a reasonable name similarity confirms the linkage. The 0.70 JW threshold is relaxed (vs 0.92 in Rule C) because the legal entity provides the primary anchor.

**Why these three?** They are the signals most available in financial services data that are not already in the FS feature set. They are also high-entropy (unlikely to match by coincidence) and interpretable to a human reviewer if they need to audit the decision.

---

## 11. Connected Components Clustering

Once match pairs are confirmed (deterministic + FS confirmed + auto-resolved), we need to group all records that transitively match each other into a single cluster.

**Example:** SIG_001 matches LPL_001. LPL_001 matches CC_001. SIG_001 does NOT directly match CC_001 (different blocking key, never compared). But all three should be in the same cluster because LPL_001 is a bridge.

This is the **connected components problem** on a graph where nodes are customer records and edges are confirmed match pairs.

### Why Not GraphFrames?

GraphFrames is the standard Databricks graph library. We avoided it because:
1. Requires the `graphframes` package installed on the cluster — creates a deployment dependency
2. Not available in all Databricks runtime versions
3. Overkill for this use case — we need only connected components, not PageRank or shortest paths

### Iterative Label Propagation

Our implementation uses pure Spark SQL in a loop:

```
1. Initialize: each customer_number gets cluster_id = itself (or smallest in its pair)
2. Propagate: for each node, take min(cluster_id) of self and all neighbors
3. Repeat until no node's cluster_id changed (changed == 0)
4. Convergence = connected components found
```

This is O(diameter × n) where diameter is the longest chain of transitive matches. In practice, customer clusters are shallow (2–6 hops), so this converges in 3–8 iterations. The loop is capped at 20 iterations as a safety guard.

**Convergence condition:** The loop stops when `changed == 0` — i.e., no node's `cluster_id` was updated in the last iteration. Checking whether the changed count is identical across two consecutive iterations is not sufficient, because that would falsely terminate if the algorithm stalled without fully converging.

**Why min(cluster_id)?** Using the lexicographically smallest customer_number as the cluster label is deterministic and reproducible. The same cluster produces the same cluster_id on every run.

---

## 12. Golden Record — Source Authority and Field Coalescing

The golden record answers: *"What is the best known value for each field, across all source records in this cluster?"*

### Source Priority

```
signature (1) > lpl (2) > creditcard (3) > trust (4)
```

This ordering reflects data quality and governance:
- **Signature** is the core banking system — highest data quality standards, regulatory oversight, longest record history
- **LPL** is the investment advisory system — strong KYC requirements, advisor-validated
- **Credit Card** is a product system — good contact data, weaker on demographic data
- **Trust** is the trust/estate system — may have older or partial records for beneficiaries

### Field Coalescing Logic

The primary record is the highest-priority source record in the cluster. For each field:
1. Use the primary record's value if non-null
2. If null, fall back to the next-highest-priority record that has a non-null value
3. Each field is sourced independently — email can come from LPL while phone comes from Credit Card

**Technical implementation:** `F.first(field, ignorenulls=True).over(priority_window)` where `priority_window` is ordered by `source_priority ASC` with `rowsBetween(UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING)`.

The `rowsBetween` specification is critical: without it, the default window frame is `UNBOUNDED_PRECEDING TO CURRENT_ROW`, meaning the highest-priority record (rank 1) only sees itself in the window and cannot pick up values from lower-priority cluster members.

### Within-Source Tiebreaking

When multiple records from the same source exist in a cluster:
1. `has_tax_id DESC` — record with SSN present preferred
2. `completeness_score DESC` — most fields populated wins
3. `customer_opening_date DESC NULLS LAST` — most recently opened account as final tiebreaker

### Traceability

`golden_customer_id` = `cluster_id`. The `gold_customer_cluster` table maps every `customer_number` to its `cluster_id`. To find all source records for a golden record:

```sql
SELECT g.*, u.*
FROM gold_customer_golden_record g
JOIN gold_customer_cluster c  ON g.golden_customer_id = c.cluster_id
JOIN silver_customer_unified u ON c.customer_number = u.customer_number
```

---

## 13. Data Quality Metrics

`gold_dq_metrics` provides operational visibility:

| Metric | Why It Matters |
|---|---|
| Completeness per field | Identifies fields with systemic gaps (e.g., SSN missing in 40% of trust records) |
| Match rate | Fraction of customers who appear in more than one source — indicates cross-system coverage |
| Cluster size distribution | Clusters of size 1 = singletons (never matched). Clusters of size > 10 = potential over-matching, worth investigating |
| Review queue size | Leading indicator of data quality; a growing queue means matching thresholds may need tuning |

---

## 14. Why This Solution Is Tight

### Defense Against False Positives (Different People Merged)

This is the catastrophic failure mode in financial services. The system defends against it through:

1. **Three independent signals required for deterministic confirmation** — Rule C requires name AND DOB AND zip, not name alone
2. **Conservative FS threshold (0.75)** — not tuned for maximum recall; tuned for precision
3. **Log-likelihood weights reflect actual population frequencies** — tax_id u=1e-8 is not arbitrary; it reflects that SSN collision between two different people is a 1-in-100M event
4. **Blocking prevents apples-vs-oranges comparisons** — we never compare a record with no SSN against a record with no name; they must share at least one blocking key
5. **Review queue for ambiguous cases** — the system does not force a decision when evidence is insufficient; it escalates
6. **Auto-resolution requires corroborating signals** — AR-1/2/3 are not "close enough" rules; they require strong secondary evidence (maiden name, shared advisor, legal entity)

### Defense Against False Negatives (Same Person Missed)

1. **Four independent blocking keys** — a true match only needs to share one
2. **m-probability set conservatively** — m(DOB) = 0.90, not 0.99, acknowledges that 10% of true matches have DOB entry errors
3. **DOB near-miss partial credit** — a year-apart DOB still contributes positive signal rather than being scored as a hard disagree
4. **Phone last-7 matching** — catches area code splits
5. **Name JW ≥ 0.92 in Rule C (not exact)** — "Robrt Smith" still matches "Robert Smith"

### Scalability

- Blocking reduces candidate pairs from O(n²) to O(n × average_block_size); average block size is typically 10–50 records
- DLT Streaming Tables enable incremental processing — only new/changed records are re-processed, not the full history
- No external library dependencies — runs on any Databricks runtime

### Explainability

Every match decision has a traceable reason:
- Deterministic matches: `deterministic_rule = "A"` (SSN match) or `"B"` (email+DOB) or `"C"` (name+DOB+zip)
- Probabilistic matches: per-field log weights stored on the pair
- Auto-resolved matches: `auto_resolve_rule = "AR-1"` (maiden name) etc.
- Review queue items: `review_reasons = "dob_near_miss,name_variant"` — human reviewer sees exactly why the system was uncertain

---

## 15. Known Limitations and Future Work

### Current Limitations

| Limitation | Impact | Notes |
|---|---|---|
| LPL, Credit Card, Trust silver notebooks have TODO_ column placeholders | Pipeline will not run end-to-end until filled | Awaiting column mapping documents from source teams |
| Signature silver has TEMP markers on DOD and opening date columns | Those fields will be null in silver until confirmed | Need CUP00301F column name confirmation |
| No `gold_customer_lineage` materialized view | Downstream consumers must join three tables manually | Can be added as a simple DLT MV |
| FS m/u parameters are literature-based, not empirically trained | Parameters may not reflect this firm's specific data quality | Ideally, a labeled sample of known-same and known-different pairs would be used to fit m/u via EM algorithm |
| Blocking key recall not measured | Unknown what fraction of true matches share at least one blocking key | Needs a ground-truth sample to measure |

### Future Work

1. **Human review application** — `gold_review_queue` contains borderline pairs; a UI for analysts to approve/reject and feed decisions back into the cluster
2. **EM algorithm for m/u estimation** — use the Expectation-Maximization algorithm on the actual data to fit field-level parameters empirically rather than using literature values
3. **Supervised learning layer** — once a labeled set of human-reviewed pairs accumulates, train a gradient-boosted classifier on the FS features as a second-stage scorer
4. **Change data capture** — track when a golden record's field source changes (e.g., signature updates its email) and propagate that change downstream
5. **`gold_customer_lineage` table** — materialized view of `(golden_customer_id, customer_number, source_system, source_priority)` for easy downstream traceability
