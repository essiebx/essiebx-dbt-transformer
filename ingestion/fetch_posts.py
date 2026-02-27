"""
Social Media Virality Engine — Ingestion Layer
Fetches posts from Reddit (no auth needed) and loads raw JSON into DuckDB.
Usage:  python fetch_posts.py [--subreddit programming] [--limit 100]
"""

import argparse
import json
import time
import duckdb
import requests
from pathlib import Path
from datetime import datetime, timezone

# ── Config ────────────────────────────────────────────────────────────────────
DB_PATH   = Path(__file__).parent.parent / "warehouse.duckdb"
RAW_TABLE = "raw_reddit_posts"

HEADERS = {
    "User-Agent": "ViralityEngine/1.0 (research project)"
}

# ── Reddit Fetcher ─────────────────────────────────────────────────────────────
def fetch_reddit(subreddit: str, limit: int = 100) -> list[dict]:
    """Fetch top posts from a subreddit using the public JSON API."""
    url = f"https://www.reddit.com/r/{subreddit}/hot.json?limit={limit}"
    resp = requests.get(url, headers=HEADERS, timeout=15)
    resp.raise_for_status()
    posts = resp.json()["data"]["children"]

    records = []
    for p in posts:
        d = p["data"]
        records.append({
            "post_id":        d.get("id"),
            "subreddit":      d.get("subreddit"),
            "title":          d.get("title"),
            "author":         d.get("author"),
            "score":          int(d.get("score", 0)),
            "upvote_ratio":   float(d.get("upvote_ratio", 0.0)),
            "num_comments":   int(d.get("num_comments", 0)),
            "url":            d.get("url"),
            "permalink":      "https://reddit.com" + d.get("permalink", ""),
            "created_utc":    int(d.get("created_utc", 0)),    # unix ts
            "is_video":       bool(d.get("is_video", False)),
            "over_18":        bool(d.get("over_18", False)),
            "fetched_at_utc": int(time.time()),                 # ingest time
            "_raw_json":      json.dumps(d),                    # full payload
        })
    return records


# ── DuckDB Loader ─────────────────────────────────────────────────────────────
def load_to_duckdb(records: list[dict], db_path: Path, table: str) -> int:
    if not records:
        print("  No records to load.")
        return 0

    con = duckdb.connect(str(db_path))

    # Create schema if it doesn't exist
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            post_id        VARCHAR,
            subreddit      VARCHAR,
            title          VARCHAR,
            author         VARCHAR,
            score          INTEGER,
            upvote_ratio   DOUBLE,
            num_comments   INTEGER,
            url            VARCHAR,
            permalink      VARCHAR,
            created_utc    BIGINT,
            is_video       BOOLEAN,
            over_18        BOOLEAN,
            fetched_at_utc BIGINT,
            _raw_json      VARCHAR,
            _loaded_at     TIMESTAMP DEFAULT current_timestamp
        )
    """)

    # Upsert: delete existing post_ids then re-insert (idempotent runs)
    ids = tuple(r["post_id"] for r in records)
    if len(ids) == 1:
        con.execute(f"DELETE FROM {table} WHERE post_id = '{ids[0]}'")
    else:
        con.execute(f"DELETE FROM {table} WHERE post_id IN {ids}")

    # Bulk insert via list-of-dicts → pandas-style via executemany
    con.executemany(f"""
        INSERT INTO {table}
            (post_id, subreddit, title, author, score, upvote_ratio,
             num_comments, url, permalink, created_utc, is_video,
             over_18, fetched_at_utc, _raw_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [
        (r["post_id"], r["subreddit"], r["title"], r["author"],
         r["score"], r["upvote_ratio"], r["num_comments"], r["url"],
         r["permalink"], r["created_utc"], r["is_video"],
         r["over_18"], r["fetched_at_utc"], r["_raw_json"])
        for r in records
    ])

    count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    con.close()
    return len(records)


# ── Entrypoint ─────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Fetch Reddit posts → DuckDB")
    parser.add_argument("--subreddit", default="programming", help="Subreddit name (default: programming)")
    parser.add_argument("--limit",     default=100, type=int,  help="Max posts to fetch (default: 100)")
    args = parser.parse_args()

    print(f"Fetching r/{args.subreddit} (limit={args.limit}) ...")
    records = fetch_reddit(args.subreddit, args.limit)
    print(f"[OK] {len(records)} posts fetched.")

    print(f"Loading into DuckDB at {DB_PATH} ...")
    n = load_to_duckdb(records, DB_PATH, RAW_TABLE)
    print(f"[OK] {n} rows upserted into '{RAW_TABLE}'.")
    print(f"\n[INFO] Run `dbt run` inside dbt_project/ to build the pipeline.")


if __name__ == "__main__":
    main()
