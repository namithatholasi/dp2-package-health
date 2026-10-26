"""Task 2 helpers: load landed JSON pages into raw_* tables in packages.duckdb.

One row per record (not per page), keyed on (repo, id), upserted so reloading the
same files never creates duplicates. _load_state records the newest updated_at per
repo and endpoint; Task 1 uses it as the watermark for incremental runs.
"""

import json
from datetime import datetime, timezone

import duckdb
import pandas as pd

from .config import DB_PATH, LOADED_MARKER, PROJECT_DIR, RAW_DIR, RAW_TABLES

# Natural key and "updated" timestamp for each endpoint's records.
KEY_FNS = {
    "commits": lambda r: r["sha"],
    "pulls": lambda r: r["number"],
    "pr_reviews": lambda r: r["id"],
    "releases": lambda r: r["id"],
}
UPDATED_FNS = {
    "commits": lambda r: (r.get("commit") or {}).get("committer", {}).get("date"),
    "pulls": lambda r: r.get("updated_at"),
    "pr_reviews": lambda r: r.get("submitted_at"),  # null for PENDING reviews
    "releases": lambda r: r.get("published_at") or r.get("created_at"),
}
ID_TYPES = {"commits": "VARCHAR", "pulls": "BIGINT", "pr_reviews": "BIGINT", "releases": "BIGINT"}


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(DB_PATH))
    con.execute("SET TimeZone = 'UTC'")
    return con


def create_tables(con) -> None:
    for endpoint, table in RAW_TABLES.items():
        con.execute(
            f"""
            create table if not exists {table} (
                repo        VARCHAR NOT NULL,
                id          {ID_TYPES[endpoint]} NOT NULL,
                updated_at  TIMESTAMP,
                fetched_at  TIMESTAMP NOT NULL,
                source_file VARCHAR NOT NULL,
                payload     JSON NOT NULL,
                primary key (repo, id)
            )"""
        )
    con.execute(
        """
        create table if not exists _load_state (
            repo           VARCHAR NOT NULL,
            endpoint       VARCHAR NOT NULL,
            max_updated_at TIMESTAMPTZ,
            rows_in_table  BIGINT,
            loaded_at      TIMESTAMPTZ NOT NULL,
            primary key (repo, endpoint)
        )"""
    )


def landed_files(endpoint: str) -> list:
    """Every landed page for an endpoint, across all repos (reviews sit one level deeper)."""
    pattern = "pr_reviews/pr_*/page_*.json" if endpoint == "pr_reviews" else f"{endpoint}/page_*.json"
    return sorted(RAW_DIR.glob(f"*/{pattern}"))


def records_frame(endpoint: str) -> pd.DataFrame:
    """Flatten landed pages into one row per record, keeping the newest copy of each key."""
    rows = []
    key_fn, upd_fn = KEY_FNS[endpoint], UPDATED_FNS[endpoint]
    for path in landed_files(endpoint):
        try:
            page = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Cannot parse landed file {path}: {exc}") from exc
        source = str(path.relative_to(PROJECT_DIR))
        for rec in page["data"]:
            rows.append(
                {
                    "repo": page["repo"],
                    "id": str(key_fn(rec)),
                    "updated_at": upd_fn(rec),
                    "fetched_at": page["fetched_at"],
                    "source_file": source,
                    "payload": json.dumps(rec),
                }
            )
    df = pd.DataFrame(rows, columns=["repo", "id", "updated_at", "fetched_at", "source_file", "payload"])
    # The same record can land on two pages (e.g. a PR updated mid-crawl): keep the latest fetch.
    return df.sort_values(["fetched_at", "source_file"]).drop_duplicates(["repo", "id"], keep="last")


def upsert(con, endpoint: str, df: pd.DataFrame) -> None:
    table = RAW_TABLES[endpoint]
    con.register("incoming", df)
    con.execute(
        f"""
        insert or replace into {table}
        select repo,
               id::{ID_TYPES[endpoint]},
               (updated_at::TIMESTAMPTZ at time zone 'UTC')::TIMESTAMP,
               (fetched_at::TIMESTAMPTZ at time zone 'UTC')::TIMESTAMP,
               source_file,
               payload::JSON
        from incoming"""
    )
    con.unregister("incoming")


def count(con, table: str) -> int:
    return con.execute(f"select count(*) from {table}").fetchall()[0][0]


def load_all(log) -> dict:
    """Upsert every landed file, prove idempotency, then update _load_state and _LOADED."""
    con = connect()
    try:
        create_tables(con)
        summary = {}
        for endpoint, table in RAW_TABLES.items():
            df = records_frame(endpoint)
            before = count(con, table)
            upsert(con, endpoint, df)
            first = count(con, table)
            # Idempotency proof: upsert the exact same records again; counts must not move.
            upsert(con, endpoint, df)
            second = count(con, table)
            log.info(
                f"{table:<18} files={len(landed_files(endpoint)):>5}  records in files={len(df):>6}  "
                f"rows before={before:>6}  after load #1={first:>6}  after load #2 (same files)={second:>6}"
            )
            if first != second:
                raise RuntimeError(f"{table}: reloading the same files changed the row count ({first} -> {second})")
            summary[table] = {"files": len(landed_files(endpoint)), "records": len(df), "before": before, "after": second}

        # Only now, with every file loaded, advance the watermarks and drop the marker.
        loaded_at = datetime.now(timezone.utc)
        for endpoint, table in RAW_TABLES.items():
            con.execute(
                f"""
                insert or replace into _load_state
                select repo, ?, max(updated_at)::TIMESTAMPTZ, count(*), ?
                from {table} group by repo""",
                [endpoint, loaded_at],
            )
        state = con.execute(
            "select repo, endpoint, max_updated_at, rows_in_table from _load_state order by repo, endpoint"
        ).df()
        log.block("_load_state after this load:", state.to_string(index=False))
    finally:
        con.close()

    LOADED_MARKER.touch()
    log.info(f"Wrote marker {LOADED_MARKER.relative_to(PROJECT_DIR)}")
    return summary
