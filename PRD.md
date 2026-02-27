# Social Media Virality Engine — Product Requirements Document

**Version:** 1.0 | **Status:** Draft | **Date:** February 27, 2026 | **Classification:** Internal

---

## 1. Overview

The Social Media Virality Engine is an end-to-end data pipeline that fetches real-time post engagement data from public social media APIs, stores it in a local DuckDB warehouse, and runs a multi-layer dbt transformation pipeline to produce a continuously updated Virality Score for every post.

The system enables analysts, data scientists, and product teams to identify which content is growing fastest at any given moment — not just which content has accumulated the most total engagement.

---

## 2. Problem Statement

### 2.1 Background

Existing social media monitoring tools rank content by total interactions (upvotes, comments, shares). This approach is biased toward older posts that have had more time to accumulate engagement. A post published 3 days ago with 10,000 upvotes appears "more viral" than a post published 1 hour ago with 2,000 upvotes — even though the newer post is growing roughly 50× faster.

### 2.2 Core Problem

There is no lightweight, self-hosted pipeline that:

- Corrects for post age when calculating virality
- Refreshes scores in near-real-time without requiring a cloud data warehouse
- Provides analyst-grade data quality through typed schemas, deduplication, and automated tests
- Runs on commodity hardware (including Kali Linux developer workstations)

### 2.3 Opportunity

By dividing total interactions by elapsed time, we can compute an "interactions-per-hour" velocity metric that surfaces genuinely trending content before it peaks — enabling timely decisions around content amplification, brand monitoring, or research curation.

---

## 3. Objectives & Success Metrics

| Objective | Success Metric |
|---|---|
| Identify viral posts before peak | Viral  tier posts identified within 2 hours of publication |
| Accurate time-adjusted scoring | Zero division-by-zero errors; minimum floor of 60s enforced |
| Idempotent, reliable ingestion | Re-running the ingestion script produces identical row counts |
| Data quality assurance | All dbt schema tests pass on every pipeline run |
| Portability | Entire stack runs on a single Linux machine with no cloud dependencies |

---

## 4. Scope

### 4.1 In Scope — v1.0

- Reddit public JSON API as the data source (no OAuth required)
- DuckDB as the embedded local data warehouse
- Three-layer dbt pipeline: Staging → Intermediate → Marts
- Virality Score: `interactions / hours_since_posted`
- Four-tier classification: Viral, Rising, Normal, Fading
- Percentile rankings globally and per-subreddit
- dbt schema tests and singular custom tests
- CLI runner script (`run_pipeline.sh`) for end-to-end execution

### 4.2 Out of Scope — v1.0

- Real-time streaming (Kafka, Flink); pipeline is batch/scheduled
- Twitter/X, TikTok, Instagram APIs
- Web dashboard or BI tool integration
- Cloud deployment or containerisation
- Machine learning-based virality prediction
- OAuth-authenticated Reddit API access (higher rate limits)

---

## 5. System Architecture

### 5.1 Component Overview

| Component | Technology | Responsibility |
|---|---|---|
| Ingestion | Python / requests | Calls Reddit API, normalises JSON, upserts to DuckDB |
| Warehouse | DuckDB | Serverless embedded SQL engine; single `.duckdb` file |
| Staging Layer | dbt VIEW | Type casting, timestamp conversion, deduplication |
| Intermediate Layer | dbt EPHEMERAL | Engagement gap calculation (`hours_since_posted`) |
| Marts Layer | dbt TABLE | Virality score, tiers, percentile ranks — queryable fact table |
| Tests | dbt test | Schema tests (unique, not_null, accepted_values) + custom singular tests |
| Orchestration | Bash / cron | `run_pipeline.sh` ties all steps together; cron for scheduling |

### 5.2 Data Flow

```
Reddit Public API
      │
      ▼
fetch_posts.py  ──→  raw_reddit_posts (DuckDB)
                           │
                           ▼
               stg_reddit_posts (VIEW)
                           │
                           ▼
        int_post_engagement_gap (EPHEMERAL CTE)
                           │
                           ▼
              fct_viral_posts (TABLE)
```

---

## 6. Data Model

### 6.1 Raw Table: `raw_reddit_posts`

| Column | Type | Description |
|---|---|---|
| `post_id` | VARCHAR | Reddit base-36 unique post identifier |
| `subreddit` | VARCHAR | Community name where the post was submitted |
| `title` | VARCHAR | Full post title text |
| `score` | INTEGER | Net upvotes (upvotes minus downvotes) |
| `upvote_ratio` | DOUBLE | Fraction of votes that are upvotes (0.0–1.0) |
| `num_comments` | INTEGER | Total comments on the post |
| `created_utc` | BIGINT | Unix epoch timestamp of post creation |
| `fetched_at_utc` | BIGINT | Unix epoch timestamp of ingestion |
| `_raw_json` | VARCHAR | Full original API payload preserved for reprocessing |

### 6.2 Mart Table: `fct_viral_posts` (key columns)

| Column | Description |
|---|---|
| `virality_score` | Core metric: `interactions / hours_since_posted` |
| `weighted_virality_score` | `virality_score × upvote_ratio` (quality-adjusted) |
| `pct_rank_global` | Global percentile rank 0–1 (1.0 = highest virality) |
| `pct_rank_in_subreddit` | Percentile rank within the same subreddit |
| `virality_tier` | Viral | Rising | Normal | Fading |
| `is_viral` | Boolean flag: TRUE when `pct_rank_global ≥ 0.90` |
| `hours_since_posted` | Engagement gap in fractional hours (min floor: 1/60 hr) |
| `age_bucket` | `under_1h` \| `1h_to_6h` \| `6h_to_24h` \| `1d_to_3d` \| `over_3d` |

---

## 7. Virality Score Formula

### 7.1 Definition

```
virality_score = interactions / hours_since_posted
```

Where:

- `interactions` = `score` (net upvotes) + `num_comments`
- `hours_since_posted` = `MAX(fetched_at_utc − created_utc, 60 seconds) ÷ 3600`
- The 60-second floor prevents division-by-zero and dampens noise from brand-new posts

### 7.2 Rationale

Dividing by time elapsed produces a velocity — the average rate of engagement accumulation per hour. This surfaces posts accelerating rapidly, regardless of their absolute age. A post with 500 interactions in 2 hours (score: 250/hr) outranks a post with 800 interactions over 20 hours (score: 40/hr).

### 7.3 Tier Classification

| Tier | Threshold | Interpretation |
|---|---|---|
| Viral | `pct_rank ≥ 0.90` | Top 10% globally — actively spreading content |
| Rising | `pct_rank ≥ 0.70` | Top 30% globally — gaining traction |
| Normal | `pct_rank ≥ 0.30` | Median engagement, standard performance |
| Fading | `pct_rank < 0.30` | Below median — engagement velocity declining |

---

## 8. Non-Functional Requirements

| Category | Requirement |
|---|---|
| Performance | Full pipeline (ingest + dbt run + dbt test) completes in under 60 seconds for 100 posts |
| Portability | No cloud dependencies; runs on any Linux machine with Python 3.10+ and Node.js |
| Idempotency | Re-running the pipeline any number of times produces the same final row count (upsert semantics) |
| Extensibility | Additional API sources (NewsAPI, Hacker News) can be added by creating a new ingestion script and staging model |
| Observability | dbt test failures are surfaced as non-zero exit codes, enabling CI/CD integration |
| Storage | Warehouse fits on a laptop SSD; a full day of hourly refreshes on r/programming ≈ 10 MB |

---

## 9. Risks & Mitigations

| Risk | Severity | Mitigation |
|---|---|---|
| Reddit rate-limiting the anonymous API | Medium | Respect crawl delay; add jitter; upgrade to OAuth for higher limits |
| Post timestamps in wrong timezone | High | All Unix timestamps cast to UTC at the staging layer; `AT TIME ZONE 'UTC'` enforced |
| Virality score biased by bot activity | Medium | `upvote_ratio` quality weight in `weighted_virality_score` penalises suspicious posts |
| DuckDB file corruption on crash mid-write | Low | DuckDB uses WAL; upsert delete-then-insert is transactional |
| API schema changes breaking ingestion | Medium | Raw JSON stored in `_raw_json` column; staging can be re-run against stored payloads |

---

## 10. Future Roadmap

### Phase 2 — Additional Sources

- NewsAPI integration for mainstream media virality tracking
- Hacker News Algolia API for tech content
- Twitter/X Academic API (rate-limited)

### Phase 3 — Persistence & Scheduling

- Time-series archive of historical virality scores
- Scheduled cron job runner with logging
- Multi-source aggregation and cross-media trend detection

---
