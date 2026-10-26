"""Task 1 helpers: crawl GitHub endpoints page by page and land each page as JSON.

Landing layout (one file per response page):
    data/raw/<owner>__<repo>/commits/page_0001.json
    data/raw/<owner>__<repo>/pulls/page_0001.json
    data/raw/<owner>__<repo>/releases/page_0001.json
    data/raw/<owner>__<repo>/pr_reviews/pr_<number>/page_0001.json

Each file stores the request metadata, the unmodified response body under "data",
and "next_url" (the Link header's rel="next" target, or null on the last page).
Saving next_url is what makes resuming possible: we can walk the pages already on
disk and pick up the crawl at the first page that is missing or unreadable.
"""

import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from .config import API_BASE, DB_PATH, LOADED_MARKER, PER_PAGE, RAW_DIR, WINDOW_START_ISO, repo_dir
from .api_client import GitHubSession, PermanentHTTPError


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def prepare_raw_dir() -> str:
    """Decide between resuming and starting fresh, per the _LOADED marker."""
    if LOADED_MARKER.exists():
        shutil.rmtree(RAW_DIR)
        RAW_DIR.mkdir(parents=True)
        return "fresh: last run fully loaded, cleared data/raw/"
    if RAW_DIR.exists() and any(RAW_DIR.rglob("page_*.json")):
        return "resume: no _LOADED marker, keeping pages already on disk"
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    return "first run: data/raw/ is empty"


def read_watermarks() -> dict:
    """Newest updated_at per (repo, endpoint) from Task 2's _load_state table."""
    if not DB_PATH.exists():
        return {}
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        exists = con.execute(
            "select count(*) from information_schema.tables where table_name = '_load_state'"
        ).fetchall()[0][0]
        if not exists:
            return {}
        rows = con.execute(
            "select repo, endpoint, strftime(max_updated_at at time zone 'UTC', '%Y-%m-%dT%H:%M:%SZ') "
            "from _load_state where max_updated_at is not null"
        ).fetchall()
    finally:
        con.close()
    return {(repo, endpoint): ts for repo, endpoint, ts in rows}


def read_page(path: Path, expected_url: str):
    """Return a landed page if it is complete and belongs to this crawl, else None.

    A half-written or corrupt file (e.g. from a crash mid-write) fails to parse; it
    is deleted and re-fetched. Writes go through a temp file + rename, so this is
    rare, but the check makes resume safe either way.
    """
    if not path.exists():
        return None
    try:
        page = json.loads(path.read_text(encoding="utf-8"))
        if page.get("url") != expected_url or "data" not in page:
            return None
        return page
    except (json.JSONDecodeError, UnicodeDecodeError):
        path.unlink()
        return None


def write_page(path: Path, page: dict) -> None:
    """Atomic write: temp file first, then rename, so a page is never half-written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(page), encoding="utf-8")
    os.replace(tmp, path)


def crawl(session: GitHubSession, repo: str, endpoint: str, first_url: str, folder: Path, stop_fn=None) -> dict:
    """Follow rel="next" links from first_url, landing one file per page.

    stop_fn(body) -> True ends pagination early (used for PRs sorted by updated).
    Returns counts of records, pages fetched, and pages skipped (already on disk).
    """
    stats = {"records": 0, "fetched": 0, "skipped": 0}
    url, page_no = first_url, 1
    while url:
        path = folder / f"page_{page_no:04d}.json"
        page = read_page(path, url)
        if page is not None:
            stats["skipped"] += 1
        else:
            body, next_url = session.get(url, repo, endpoint)
            if stop_fn is not None and stop_fn(body):
                next_url = None
            page = {
                "repo": repo,
                "endpoint": endpoint,
                "url": url,
                "page": page_no,
                "fetched_at": utc_now_iso(),
                "next_url": next_url,
                "data": body,
            }
            write_page(path, page)
            stats["fetched"] += 1
        stats["records"] += len(page["data"])
        url = page["next_url"]
        page_no += 1
    return stats


def pr_numbers_needing_reviews(repo: str, updated_since: str) -> list:
    """PRs created in the window AND updated since the cutoff, read from the landed pulls pages.

    On a full run the cutoff is the window start (every in-window PR); on an incremental
    run it is the pulls watermark, so only new or updated PRs get a reviews call.
    """
    numbers = set()
    for path in sorted((repo_dir(repo) / "pulls").glob("page_*.json")):
        for pr in json.loads(path.read_text(encoding="utf-8"))["data"]:
            if pr["created_at"] >= WINDOW_START_ISO and pr["updated_at"] >= updated_since:
                numbers.add(pr["number"])
    return sorted(numbers)


COMMIT_LOOKBACK = timedelta(days=3)


def commits_since(watermark):
    """`since` for the commits endpoint: the window start, or the watermark minus a lookback.

    `since` filters on commit date, and a commit can be pushed after a newer one was
    already loaded (clock skew, a merge of an older branch). Re-asking for a few
    days costs one page, and Task 2's upsert removes the overlap.
    """
    if watermark is None:
        return WINDOW_START_ISO
    start = datetime.strptime(watermark, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) - COMMIT_LOOKBACK
    return max(start.strftime("%Y-%m-%dT%H:%M:%SZ"), WINDOW_START_ISO)


PR_QUERY = """
query($owner: String!, $name: String!, $cursor: String) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    pullRequests(first: 50, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number state url createdAt updatedAt closedAt mergedAt
        author { login __typename }
        reviews(first: 100) {
          totalCount
          nodes { databaseId state submittedAt author { login __typename } }
        }
      }
    }
  }
}
"""


def crawl_graphql_pulls(session: GitHubSession, repo: str, cutoff: str, folder: Path) -> dict:
    """PRs with their reviews via GraphQL, 50 PRs per query, following endCursor.

    Same landing/resume idea as crawl(): one file per response page, holding the
    unmodified response "data", the cursor it was requested with, and next_cursor.
    Newest-updated first; stops once a page ends before the cutoff.
    """
    owner, name = repo.split("/")
    stats = {"records": 0, "fetched": 0, "skipped": 0}
    cursor, page_no = None, 1
    while True:
        path = folder / f"page_{page_no:04d}.json"
        page = None
        if path.exists():
            try:
                page = json.loads(path.read_text(encoding="utf-8"))
                if page.get("cursor") != cursor or "data" not in page:
                    page = None
            except (json.JSONDecodeError, UnicodeDecodeError):
                path.unlink()
        if page is not None:
            stats["skipped"] += 1
        else:
            data = session.graphql(PR_QUERY, {"owner": owner, "name": name, "cursor": cursor}, repo)
            conn = data["repository"]["pullRequests"]
            nodes = conn["nodes"]
            done = not conn["pageInfo"]["hasNextPage"] or (nodes and nodes[-1]["updatedAt"] < cutoff)
            page = {
                "repo": repo,
                "endpoint": "graphql_pulls",
                "url": f"{API_BASE}/graphql",
                "cursor": cursor,
                "page": page_no,
                "fetched_at": utc_now_iso(),
                "next_cursor": None if done else conn["pageInfo"]["endCursor"],
                "data": data,
            }
            write_page(path, page)
            stats["fetched"] += 1
        stats["records"] += len(page["data"]["repository"]["pullRequests"]["nodes"])
        cursor = page["next_cursor"]
        if cursor is None:
            return stats
        page_no += 1


def prs_with_many_reviews(repo: str) -> list:
    """PRs whose reviews didn't fit in GraphQL's first 100; fetched via REST instead."""
    numbers = []
    for path in sorted((repo_dir(repo) / "graphql_pulls").glob("page_*.json")):
        for pr in json.loads(path.read_text(encoding="utf-8"))["data"]["repository"]["pullRequests"]["nodes"]:
            if pr["createdAt"] >= WINDOW_START_ISO and pr["reviews"]["totalCount"] > 100:
                numbers.append(pr["number"])
    return numbers


def rest_reviews(session: GitHubSession, repo: str, numbers: list, log) -> dict:
    """One REST reviews crawl per PR number."""
    base, out = f"{API_BASE}/repos/{repo}", repo_dir(repo)
    stats = {"records": 0, "fetched": 0, "skipped": 0, "prs": len(numbers), "failed": 0}
    for i, number in enumerate(numbers, 1):
        try:
            s = crawl(
                session,
                repo,
                "pr_reviews",
                f"{base}/pulls/{number}/reviews?per_page={PER_PAGE}",
                out / "pr_reviews" / f"pr_{number}",
            )
        except PermanentHTTPError as exc:
            stats["failed"] += 1
            log.warning(f"{repo} PR #{number}: reviews not fetched ({exc}); will retry next run")
            continue
        for key in ("records", "fetched", "skipped"):
            stats[key] += s[key]
        if i % 500 == 0:
            log.info(f"{repo}: reviews for {i}/{len(numbers)} PRs done")
    return stats


def extract_repo(session: GitHubSession, repo: str, watermarks: dict, log, ingest: str = "rest") -> dict:
    """Commits and releases (REST), then PRs + reviews via REST or GraphQL."""
    base = f"{API_BASE}/repos/{repo}"
    out = repo_dir(repo)
    results = {}

    since = commits_since(watermarks.get((repo, "commits")))
    results["commits"] = crawl(
        session, repo, "commits", f"{base}/commits?since={since}&per_page={PER_PAGE}", out / "commits"
    )
    results["releases"] = crawl(session, repo, "releases", f"{base}/releases?per_page={PER_PAGE}", out / "releases")

    # PRs have no date filter: newest-updated first, stop once a page ends past the cutoff.
    pr_cutoff = watermarks.get((repo, "pulls"), WINDOW_START_ISO)

    if ingest == "graphql":
        # One query returns 50 PRs with up to 100 reviews each (replaces ~50 REST calls).
        results["graphql_pulls"] = crawl_graphql_pulls(session, repo, pr_cutoff, out / "graphql_pulls")
        results["pr_reviews"] = rest_reviews(session, repo, prs_with_many_reviews(repo), log)
    else:
        def past_cutoff(body) -> bool:
            return bool(body) and body[-1]["updated_at"] < pr_cutoff

        results["pulls"] = crawl(
            session,
            repo,
            "pulls",
            f"{base}/pulls?state=all&sort=updated&direction=desc&per_page={PER_PAGE}",
            out / "pulls",
            stop_fn=past_cutoff,
        )
        # One reviews call per PR created in the window (only new/updated PRs on incremental runs).
        results["pr_reviews"] = rest_reviews(session, repo, pr_numbers_needing_reviews(repo, pr_cutoff), log)

    for endpoint, s in results.items():
        log.info(
            f"{repo:<26} {endpoint:<13} records={s['records']:>6}  "
            f"pages fetched={s['fetched']:>5}  skipped (on disk)={s['skipped']:>5}"
        )
    return results
