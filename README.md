#  Social Media Virality Engine

> A dbt + DuckDB pipeline that surfaces the fastest-growing Reddit posts in real time.

![Python 3.10+](https://img.shields.io/badge/Python-3.10+-blue) ![DuckDB](https://img.shields.io/badge/DuckDB-SQL-yellow) ![dbt](https://img.shields.io/badge/dbt--duckdb-1.0-orange) ![Reddit API](https://img.shields.io/badge/Reddit-Public_API-red)

---

## What It Does

The Virality Engine fetches Reddit posts and computes a **Virality Score**: how many interactions (upvotes + comments) each post earns per hour. This corrects for age — a 2-hour-old post with 500 interactions is scored higher than a 3-day-old post with 2,000 interactions, because the former is growing far faster.

```
virality_score = interactions / hours_since_posted
```

| Tier | Threshold | Meaning |
|---|---|---|
| Viral | Top 10% | Content accelerating rapidly — act now |
| Rising | Top 30% | Gaining momentum — worth watching |
| Normal | 30–70% | Average engagement velocity |
| Fading | Bottom 30% | Past peak, engagement slowing |

---

## Quick Start

### Prerequisites

- Python 3.10+
- pip

### 1. Install Dependencies

```bash
pip3 install dbt-duckdb duckdb requests

# Verify
dbt --version
```

### 2. Run the Full Pipeline

```bash
# From the project root
bash run_pipeline.sh programming 100

# Fetch a different subreddit
bash run_pipeline.sh datascience 50
```

This single command: fetches posts from Reddit → upserts into DuckDB → runs all three dbt layers → runs all dbt tests → prints the top viral posts to your terminal.

---

## Project Structure

```
virality_engine/
├── ingestion/
│   └── fetch_posts.py                          # Fetch Reddit posts, upsert into DuckDB
├── dbt_project/
│   ├── dbt_project.yml                         # dbt project config and materialization settings
│   ├── profiles.yml                            # DuckDB connection profile
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   ├── stg_reddit_posts.sql            # Layer 1: Clean types, fix timestamps, deduplicate
│   │   │   └── stg_reddit_posts.yml
│   │   ├── intermediate/
│   │   │   └── int_post_engagement_gap.sql     # Layer 2: Compute hours_since_posted + age_bucket
│   │   └── marts/
│   │       ├── fct_viral_posts.sql             # Layer 3: Virality score, tiers, percentile ranks
│   │       └── fct_viral_posts.yml
│   ├── macros/
│   │   └── helpers.sql                         # Reusable unix_to_utc() and virality_score() macros
│   └── tests/
│       └── assert_virality_score_positive.sql  # Custom test: no negative scores
├── run_pipeline.sh                             # One-shot orchestrator: ingest → transform → test
└── README.md
```

---

## Pipeline Layers

### Layer 1 — Staging (`VIEW`)

**Model:** `stg_reddit_posts`

- Casts all columns to correct SQL types
- Converts Unix epoch integers to UTC TIMESTAMP with `AT TIME ZONE 'UTC'`
- Deduplicates by `post_id`, keeping the most recently fetched snapshot
- Derives `interactions = score + num_comments` for downstream use

### Layer 2 — Intermediate (`EPHEMERAL`)

**Model:** `int_post_engagement_gap`

- Computes `hours_since_posted = (fetched_at_utc − created_at_utc) / 3600`
- Enforces a 60-second minimum floor to prevent division-by-zero
- Adds `age_bucket` label: `under_1h` | `1h_to_6h` | `6h_to_24h` | `1d_to_3d` | `over_3d`
- Materialised as EPHEMERAL — no physical table, inlined as a CTE

### Layer 3 — Marts (`TABLE`)

**Model:** `fct_viral_posts`

- Computes `virality_score = interactions / hours_since_posted`
- Computes `weighted_virality_score = virality_score × upvote_ratio`
- Ranks posts globally and per-subreddit using `PERCENT_RANK()`
- Classifies each post into a virality tier (Viral | Rising | Normal | Fading)
- Materialised as a TABLE for fast downstream queries

---

## Querying the Warehouse

Connect directly with the DuckDB CLI:

```bash
duckdb warehouse.duckdb
```

**Top viral posts right now:**

```sql
SELECT global_rank, virality_tier, virality_score,
       subreddit, LEFT(title, 80) AS title, hours_since_posted
FROM marts.fct_viral_posts
WHERE is_viral = TRUE
LIMIT 10;
```

**Posts exploding right now (under 1 hour old):**

```sql
SELECT title, virality_score, interactions
FROM marts.fct_viral_posts
WHERE age_bucket = 'under_1h'
ORDER BY virality_score DESC
LIMIT 20;
```

**Virality by subreddit:**

```sql
SELECT subreddit,
       COUNT(*)                      AS total_posts,
       SUM(is_viral::INT)             AS viral_posts,
       ROUND(AVG(virality_score), 2)  AS avg_score
FROM marts.fct_viral_posts
GROUP BY 1
ORDER BY 4 DESC;
```

---

## Running Individual Steps

**Ingest only:**

```bash
python3 ingestion/fetch_posts.py --subreddit worldnews --limit 100
```

**dbt only (after ingestion):**

```bash
cd dbt_project
dbt run    --profiles-dir . --project-dir .
dbt test   --profiles-dir . --project-dir .
dbt compile --profiles-dir . --project-dir .   # inspect generated SQL
```

---

## Scheduling Automatic Refreshes

Add a cron job to refresh the pipeline every 15 minutes:

```bash
crontab -e

# Add this line:
*/15 * * * * bash /path/to/virality_engine/run_pipeline.sh >> /var/log/virality.log 2>&1
```

---

## dbt Tests

The following tests run automatically as part of `run_pipeline.sh`:

- `post_id` is unique and not null (`stg_reddit_posts`, `fct_viral_posts`)
- `interactions`, `created_at_utc`, `fetched_at_utc` are not null
- `virality_tier` accepts only: `Viral`, `Rising`, `Normal`, `Fading`
- Custom singular test: no row in `fct_viral_posts` has `virality_score < 0`

---

## Documentation

- **[PRD.md](PRD.md)** — Product Requirements Document with full system design
- **[README.md](README.md)** — This file
│  │  • Deduplication • interactions = score + comments      │     │
│  └──────────────────────────┬──────────────────────────────┘     │
│                             │                                    │
│  ┌──────────────────────────▼──────────────────────────────┐     │
│  │  INTERMEDIATE  (dbt EPHEMERAL CTE)                      │     │
│  │  int_post_engagement_gap                                │     │
│  │  • hours_since_posted = (fetched_at - created_at) / 3600│     │
│  │  • seconds_since_posted  • age_bucket label             │     │
│  └──────────────────────────┬──────────────────────────────┘     │
│                             │                                    │
│  ┌──────────────────────────▼──────────────────────────────┐     │
│  │  MARTS  (dbt TABLE)                                     │     │
│  │  fct_viral_posts                                        │     │
│  │  • virality_score = interactions / hours_since_posted   │     │
│  │  • weighted_virality_score  (× upvote_ratio)            │     │
│  │  • pct_rank_global / pct_rank_in_subreddit              │     │
│  │  • virality_tier: Viral | Rising | Normal | Fading│     │
│  └─────────────────────────────────────────────────────────┘     │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## Virality Formula

```
virality_score = interactions / hours_since_posted

interactions   = score (upvotes) + num_comments
hours_elapsed  = MAX(fetched_at_utc - created_utc, 60s) / 3600
```

> A post with **500 interactions in 2 hours** scores **250/hr** and would
> outrank one with **800 interactions over 20 hours** (40/hr) — even though
> the latter has more total engagement.

---

## Project Structure

```
virality_engine/
├── ingestion/
│   └── fetch_posts.py          # API → DuckDB ingest
├── dbt_project/
│   ├── dbt_project.yml         # dbt config
│   ├── profiles.yml            # DuckDB connection
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml             # raw source declaration
│   │   │   ├── stg_reddit_posts.sql    # Layer 1: clean + cast
│   │   │   └── stg_reddit_posts.yml    # schema tests
│   │   ├── intermediate/
│   │   │   └── int_post_engagement_gap.sql  # Layer 2: engagement gap
│   │   └── marts/
│   │       ├── fct_viral_posts.sql     # Layer 3: virality score
│   │       └── fct_viral_posts.yml     # schema + accepted_values tests
│   ├── macros/
│   │   └── helpers.sql         # unix_to_utc(), virality_score()
│   └── tests/
│       └── assert_virality_score_positive.sql
├── run_pipeline.sh             # One-shot orchestrator
└── README.md
```

---

## Setup (Kali Linux)

```bash
# 1. Install Python dependencies
pip3 install dbt-duckdb duckdb requests

# 2. (Optional) verify dbt
dbt --version

# 3. Run the full pipeline
bash run_pipeline.sh programming 100

# Run on a different subreddit
bash run_pipeline.sh datascience 50
```

---

## Running Individual Steps

```bash
# Ingest only
python3 ingestion/fetch_posts.py --subreddit worldnews --limit 100

# dbt only (after ingestion)
cd dbt_project
dbt run   --profiles-dir . --project-dir .
dbt test  --profiles-dir . --project-dir .

# See generated SQL
dbt compile --profiles-dir . --project-dir .
```

---

## Querying the Warehouse

```sql
-- Connect
duckdb warehouse.duckdb

-- Top 10 viral posts right now
SELECT global_rank, virality_tier, virality_score,
       subreddit, LEFT(title,80) AS title, hours_since_posted
FROM marts.fct_viral_posts
WHERE is_viral = TRUE
LIMIT 10;

-- Virality by subreddit
SELECT subreddit,
       COUNT(*)                         AS total_posts,
       SUM(is_viral::INT)               AS viral_posts,
       ROUND(AVG(virality_score), 2)    AS avg_score
FROM marts.fct_viral_posts
GROUP BY 1
ORDER BY 4 DESC;

-- Posts exploding right now (young AND high score)
SELECT title, virality_score, age_bucket, interactions
FROM marts.fct_viral_posts
WHERE age_bucket = 'under_1h'
ORDER BY virality_score DESC
LIMIT 20;
```

---

## Extending the Pipeline

| Goal | Change |
|------|--------|
| Add NewsAPI | Create `ingestion/fetch_news.py` + `models/staging/stg_news_articles.sql` |
| Schedule refreshes | `crontab -e` → `*/15 * * * * bash /path/to/run_pipeline.sh` |
| Persist history | Change `fct_viral_posts` materialization to `incremental` |
| Dashboard | Point Metabase / Evidence.dev at `warehouse.duckdb` |
