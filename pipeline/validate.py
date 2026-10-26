"""Task 4 helpers (pure Python + SQL, no dbt): end-to-end checks, outliers, statistics.

Durations are read from the marts dbt built; nothing is recomputed here.
"""

import duckdb
import pandas as pd

from .config import DB_PATH, RAW_TABLES
from .load import records_frame

# Raw rows that staging drops on purpose, so raw count = staging count + these.
STAGING = {
    "commits": ("stg_commits", "false"),
    "pulls": ("stg_pull_requests", "false"),
    "pr_reviews": ("stg_pr_reviews", "payload ->> '$.state' = 'PENDING'"),
    "releases": ("stg_releases", "coalesce((payload ->> '$.draft')::BOOLEAN, false)"),
}

# Tukey "far out" fence: values above Q3 + 3*IQR are flagged.
IQR_MULTIPLIER = 3.0


def connect():
    con = duckdb.connect(str(DB_PATH), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    return con


def completeness_checks(con, log) -> list:
    """Files -> raw -> staging reconciliation, plus a commit in every complete month."""
    failures = []
    rows = []
    for endpoint, raw_table in RAW_TABLES.items():
        stg_table, dropped_rule = STAGING[endpoint]
        files = records_frame(endpoint)
        file_keys = set(zip(files["repo"], files["id"]))
        raw_keys = set(con.execute(f"select repo, id::VARCHAR from {raw_table}").fetchall())
        missing = file_keys - raw_keys
        if missing:
            failures.append(f"{raw_table}: {len(missing)} records in data/raw/ missing from the table, e.g. {sorted(missing)[:3]}")

        counts = con.execute(
            f"""
            with raw as (
                select repo, count(*) as raw_rows, sum(({dropped_rule})::INT) as dropped
                from {raw_table} group by repo
            ),
            stg as (select repo, count(*) as stg_rows from {stg_table} group by repo)
            select raw.repo, raw_rows, coalesce(dropped, 0) as dropped, coalesce(stg_rows, 0) as stg_rows
            from raw left join stg using (repo) order by raw.repo"""
        ).fetchall()
        file_counts = files.groupby("repo").size().to_dict()
        for repo, raw_rows, dropped, stg_rows in counts:
            ok = raw_rows == stg_rows + dropped
            rows.append([endpoint, repo, file_counts.get(repo, 0), raw_rows, stg_rows, dropped, "OK" if ok else "MISMATCH"])
            if not ok:
                failures.append(f"{endpoint} {repo}: raw={raw_rows} != staging={stg_rows} + dropped={dropped}")

    table = pd.DataFrame(rows, columns=["endpoint", "repo", "in_files", "raw_rows", "stg_rows", "dropped_by_rule", "status"])
    log.block("Completeness: landed files -> raw tables -> staging models", table.to_string(index=False))

    gaps = con.execute(
        "select repo, month from mart_repo_monthly where not is_partial_month and commits = 0 order by repo, month"
    ).df()
    if len(gaps):
        failures.append(f"Months with zero commits:\n{gaps.to_string(index=False)}")
    else:
        months = con.execute("select count(distinct month) from mart_repo_monthly where not is_partial_month").fetchall()[0][0]
        log.info(f"Every repo has commits in all {months} complete months of the window")
    return failures


def outlier_report(con, log) -> dict:
    """Flag time-to-merge and weekly-commit values above Q3 + 3*IQR (per repo)."""
    merge = con.execute(
        f"""
        with q as (
            select repo,
                   quantile_cont(hours_to_merge, 0.25) as q1,
                   quantile_cont(hours_to_merge, 0.75) as q3
            from fct_pull_requests where is_merged group by repo
        )
        select f.repo, f.number, round(f.hours_to_merge / 24, 1) as days_to_merge,
               round((q.q3 + {IQR_MULTIPLIER} * (q.q3 - q.q1)) / 24, 1) as cutoff_days,
               f.author_is_bot
        from fct_pull_requests f join q using (repo)
        where f.is_merged and f.hours_to_merge > q.q3 + {IQR_MULTIPLIER} * (q.q3 - q.q1)
        order by f.repo, f.hours_to_merge desc"""
    ).df()

    weekly = con.execute(
        f"""
        with weeks as (
            select repo, unnest(generate_series(
                date_trunc('week', TIMESTAMP '2024-01-01'),
                date_trunc('week', max(committed_at)::TIMESTAMP),
                interval 7 day))::DATE as week
            from stg_commits group by repo
        ),
        counts as (
            select repo, date_trunc('week', committed_at)::DATE as week,
                   count(*) as commits, sum(is_bot::INT) as bot_commits
            from stg_commits group by 1, 2
        ),
        w as (
            select weeks.repo, weeks.week, coalesce(commits, 0) as commits, coalesce(bot_commits, 0) as bot_commits
            from weeks left join counts using (repo, week)
        ),
        q as (
            select repo, quantile_cont(commits, 0.25) as q1, quantile_cont(commits, 0.75) as q3
            from w group by repo
        )
        select w.repo, w.week, w.commits, w.bot_commits, q.q3 + {IQR_MULTIPLIER} * (q.q3 - q.q1) as cutoff
        from w join q using (repo)
        where w.commits > q.q3 + {IQR_MULTIPLIER} * (q.q3 - q.q1)
        order by w.repo, w.week"""
    ).df()

    log.info(f"Outlier rule: value > Q3 + {IQR_MULTIPLIER:g} x IQR, computed separately for each repo")
    summary = merge.groupby("repo").agg(flagged=("number", "count"), cutoff_days=("cutoff_days", "first"))
    log.block("Time to merge: flagged PRs per repo", summary.to_string() if len(summary) else "  none")
    if len(merge):
        log.block("Time to merge: top 5 flagged PRs per repo", merge.groupby("repo").head(5).to_string(index=False))
    log.block("Weekly commits: flagged weeks", weekly.to_string(index=False) if len(weekly) else "  none")
    log.info(
        "Decision: KEEP all flagged records. They are real events (long-lived PRs that finally merged, "
        "release or migration weeks), and every scored metric uses medians, shares, or slopes that "
        "these few values cannot drag far. Dropping them would hide genuine slow review cycles."
    )
    return {"merge_outliers": len(merge), "weekly_commit_outliers": len(weekly)}


def descriptive_stats(con, log) -> pd.DataFrame:
    """Per repo: median and p90 for time to first review and to merge, plus rates."""
    stats = con.execute(
        """
        with d as (
            select repo,
                   median(hours_to_first_review)              as review_median_h,
                   quantile_cont(hours_to_first_review, 0.9)  as review_p90_h,
                   median(hours_to_merge)                     as merge_median_h,
                   quantile_cont(hours_to_merge, 0.9)         as merge_p90_h,
                   count(*)                                   as prs_in_window
            from fct_pull_requests group by repo
        )
        select d.*, h.commits_per_week, h.releases_per_year
        from d join mart_health_inputs h using (repo)
        order by repo"""
    ).df()
    log.block("Descriptive statistics (hours unless noted)", stats.round(1).to_string(index=False))
    return stats


def run_validation(log) -> dict:
    con = connect()
    try:
        failures = completeness_checks(con, log)
        outliers = outlier_report(con, log)
        stats = descriptive_stats(con, log)
    finally:
        con.close()
    if failures:
        for f in failures:
            log.error(f)
        raise ValueError(f"Validation failed with {len(failures)} problem(s); see log above")
    log.info("All completeness checks passed")
    return {"outliers": outliers, "repos": len(stats)}
