#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# run_pipeline.sh  —  Social Media Virality Engine
# Orchestrates: fetch → dbt run → dbt test → quick preview
# Usage:  bash run_pipeline.sh [subreddit] [limit]
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

SUBREDDIT="${1:-programming}"
LIMIT="${2:-100}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Activate venv if it exists
if [ -f "${SCRIPT_DIR}/.venv/bin/activate" ]; then
    source "${SCRIPT_DIR}/.venv/bin/activate"
fi

echo "=========================================================="
echo "  Social Media Virality Engine"
echo "  Subreddit: r/${SUBREDDIT} | Limit: ${LIMIT}"
echo "=========================================================="

# ── Step 1: Ingest ────────────────────────────────────────────────────────────
echo ""
echo "▶ Step 1/4 — Fetching posts from Reddit…"
python3 "${SCRIPT_DIR}/ingestion/fetch_posts.py" \
    --subreddit "${SUBREDDIT}" \
    --limit "${LIMIT}"

# ── Step 2: dbt run ────────────────────────────────────────────────────────────
echo ""
echo "▶ Step 2/4 — Running dbt transformations…"
cd "${SCRIPT_DIR}/dbt_project"
dbt run --profiles-dir . --project-dir .

# ── Step 3: dbt test ──────────────────────────────────────────────────────────
echo ""
echo "▶ Step 3/4 — Running dbt tests…"
dbt test --profiles-dir . --project-dir .

# ── Step 4: Preview top viral posts ───────────────────────────────────────────
echo ""
echo "▶ Step 4/4 — Top 10 viral posts right now:"
echo ""
# ── Step 4: Preview top viral posts ───────────────────────────────────────────
echo ""
echo "▶ Step 4/4 — Top 10 posts by virality:"
echo ""

source "${SCRIPT_DIR}/.venv/bin/activate" 2>/dev/null || true

python3 << 'PYEOF'
import duckdb

db = duckdb.connect("warehouse.duckdb")

rows = db.execute("""
    SELECT
        global_rank     AS "#",
        virality_tier   AS tier,
        ROUND(virality_score, 1) AS score,
        SUBSTR(subreddit, 1, 15) AS sub,
        SUBSTR(title, 1, 60) AS title,
        ROUND(hours_since_posted, 1) AS hrs,
        interactions AS ixn
    FROM raw_marts.fct_viral_posts
    ORDER BY global_rank
    LIMIT 10
""").fetchall()

print(f"{'#':<4} {'Tier':<12} {'Score':>7} {'Sub':<15} {'Title':<62} {'Hrs':>5} {'IXN':>6}")
print("─" * 115)
for r in rows:
    rank, tier, score, sub, title, hrs, ixn = r
    print(f"{rank:<4} {tier:<12} {score:>7} {sub:<15} {title:<62} {hrs:>5.1f} {ixn:>6}")

db.close()
PYEOF

echo ""
echo "=========================================================="
echo "  Pipeline complete! Query warehouse.duckdb to explore."
echo "  Try: duckdb warehouse.duckdb"
echo "          SELECT * FROM marts.fct_viral_posts LIMIT 20;"
echo "=========================================================="
