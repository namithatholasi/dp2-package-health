"""Task 5 helpers: composite health score from mart_health_inputs.

Method
------
1. Read one row per repo from mart_health_inputs (rates, shares, medians, slopes only).
2. Standardize each metric across the three repos with a z-score, then flip its sign
   when lower is healthier, so for every metric + means healthier than the group.
3. Dimension subscore = average z of that dimension's metrics.
4. Composite score = weighted sum of the dimension subscores (weights below sum to 1).
5. Rank by composite score, highest = healthiest.
"""

import duckdb
import pandas as pd

from .config import DB_PATH

# =============================================================================
# THE 12 METRICS USED TO RANK THE 3 PACKAGES
# =============================================================================
# Each line is: (metric name, category, direction)
#   direction +1 = HIGHER is healthier
#   direction -1 = LOWER is healthier (its z-score gets flipped so + always = healthier)
#
# RULE FOR ALL 12: every metric is a percentage, a median, a rate, or a trend -
# NEVER a raw total. WHY: scikit-learn is ~5x bigger than the others, so raw totals
# (total commits, total PRs) would make it win just for being big.
# Stars and forks are NOT used: they measure popularity, not health.
#
# The numbers in [brackets] are my real results: dask / plotly.py / scikit-learn.
METRICS = [
    # ---------------------------------------------------------------------------
    # 1. RESPONSIVENESS - "Does anyone answer contributors?"   (weight 25%)
    # ---------------------------------------------------------------------------
    # How many hours a typical PR waits before someone looks at it.
    # Bots and the PR's own author don't count (they aren't a maintainer responding).
    # Median, not average, so one PR that waited months can't skew it.
    # Lower = healthier.   [12.3 h / 16.1 h / 12.9 h]
    ("median_hours_to_first_review", "Responsiveness", -1),
    # Share of PRs that got a review within 7 days. Catches PRs that are NEVER
    # reviewed (the median above skips those). Higher = healthier.   [57% / 55% / 64%]
    ("pct_reviewed_within_7d", "Responsiveness", +1),
    # Share of accepted (merged) PRs where someone actually approved them,
    # i.e. real review happens before code goes in. Higher = healthier.   [76% / 92% / 99%]
    ("pct_merged_with_approval", "Responsiveness", +1),

    # ---------------------------------------------------------------------------
    # 2. THROUGHPUT - "Does contributors' work get accepted?"   (weight 20%)
    # ---------------------------------------------------------------------------
    # Of PRs that are finished, the share that were accepted (merged) instead of
    # rejected (closed without merging). Higher = healthier.   [87% / 80% / 70%]
    ("merge_rate", "Throughput", +1),
    # How many hours a typical accepted PR takes from opening to being merged.
    # Lower = healthier.   [12.3 h / 40.0 h / 35.5 h]
    ("median_hours_to_merge", "Throughput", -1),

    # ---------------------------------------------------------------------------
    # 3. BACKLOG - "Are PRs piling up?"   (weight 15%)
    # ---------------------------------------------------------------------------
    # Share of open PRs with no activity for 180+ days (forgotten PRs).
    # Lower = healthier.   [22% / 18% / 33%]
    ("pct_open_stale", "Backlog", -1),
    # Is the pile of open PRs growing? Growth of "open PRs at month end" over the
    # LAST 12 months, as % per month. (From my professor's "PRs open at a time" note.)
    # Only the last 12 months, because counting starts Jan 2024, so the pile starts
    # at zero and fills up - that early "growth" isn't real.
    # Lower = healthier.   [+11.8% / +3.5% / +3.8% per month]
    ("open_backlog_trend_pct", "Backlog", -1),

    # ---------------------------------------------------------------------------
    # 4. ACTIVITY TREND - "Is the project growing or shrinking?"   (weight 15%)
    # ---------------------------------------------------------------------------
    # Are monthly commits going up or down over the window? A trend line (slope)
    # shown as % per month, so big and small projects compare fairly.
    # Higher = healthier.   [-7.5% / -1.0% / -0.9% per month]
    ("commit_trend_pct", "Activity trend", +1),

    # ---------------------------------------------------------------------------
    # 5. CONTRIBUTOR BASE - "Does it depend on a few people?"   (weight 15%)
    # ---------------------------------------------------------------------------
    # Is the number of people opening PRs each month going up? (% per month,
    # bots excluded.) Higher = healthier.   [+2.1% / +2.7% / +2.1% per month]
    ("contributor_trend_pct", "Contributor base", +1),
    # Share of accepted PRs written by the 5 busiest people ("bus factor": if a few
    # people do most of the work, losing them hurts the project).
    # Lower = healthier.   [70% / 70% / 40%]
    ("top5_author_share", "Contributor base", -1),

    # ---------------------------------------------------------------------------
    # 6. RELEASE CADENCE - "Do users get new versions?"   (weight 10%)
    # ---------------------------------------------------------------------------
    # How many releases per year. Higher = healthier.   [15.6 / 10.3 / 5.3]
    ("releases_per_year", "Release cadence", +1),
    # How irregular the gaps between releases are (coefficient of variation:
    # spread of the gaps divided by their average). Steady releases beat random
    # bursts. Lower = healthier.   [0.94 / 0.69 / 0.66]
    ("release_gap_cv", "Release cadence", -1),
]

# =============================================================================
# THE WEIGHTS: how much each category counts toward the final score (adds up to 100%)
# =============================================================================
# Responsiveness 25% - counts MOST: if nobody responds to contributors, that's the
#                      first sign a project is losing its maintainers.
# Throughput     20% - contributions need to actually get accepted.
# Backlog        15% - a growing pile of PRs means maintainers are overwhelmed.
# Activity trend 15% - a shrinking project is a risk even if it's busy today.
# Contributor    15% - depending on a few people is fragile.
# Release        10% - counts LEAST: how often a project releases is mostly its own
#                      policy choice (scheduled vs. as-needed), not a sign of health.
# NOTE: the top two are close. Moving 5% from Responsiveness to Backlog would make
# plotly.py #1 instead of scikit-learn - the weights are a judgment call.
# Final result: scikit-learn #1 (+0.16), plotly.py #2 (+0.08), dask #3 (-0.24).
WEIGHTS = {
    "Responsiveness": 0.25,
    "Throughput": 0.20,
    "Backlog": 0.15,
    "Activity trend": 0.15,
    "Contributor base": 0.15,
    "Release cadence": 0.10,
}
assert abs(sum(WEIGHTS.values()) - 1) < 1e-9


def zscores(inputs: pd.DataFrame, log) -> pd.DataFrame:
    """Direction-adjusted z-score per metric; + is always healthier."""
    z = pd.DataFrame(index=inputs.index)
    for col, _, direction in METRICS:
        values = inputs[col].astype(float)
        if values.isna().any():
            # e.g. release_gap_cv needs 2+ releases. Treat missing as the worst observed value.
            worst = values.max() if direction < 0 else values.min()
            log.warning(f"{col}: missing for {list(values[values.isna()].index)}; filled with worst value {worst}")
            values = values.fillna(worst)
        sd = values.std(ddof=0)
        z[col] = 0.0 if sd == 0 or pd.isna(sd) else direction * (values - values.mean()) / sd
    return z


def score(log) -> pd.DataFrame:
    con = duckdb.connect(str(DB_PATH))
    try:
        inputs = con.execute("select * from mart_health_inputs order by repo").df().set_index("repo")
        log.block("Metric inputs (from mart_health_inputs)", inputs.round(3).T.to_string())

        z = zscores(inputs, log)
        dims = list(WEIGHTS)
        sub = pd.DataFrame(
            {d: z[[c for c, dim, _ in METRICS if dim == d]].mean(axis=1) for d in dims}, index=z.index
        )
        ranked = sub.copy()
        ranked["score"] = sum(sub[d] * w for d, w in WEIGHTS.items())
        ranked["rank"] = ranked["score"].rank(ascending=False, method="min").astype(int)
        ranked = ranked.sort_values("rank").reset_index()
        ranked = ranked[["rank", "repo", "score"] + dims]

        log.block("Direction-adjusted z-scores (+ = healthier)", z.round(2).T.to_string())
        log.block("HEALTH RANKING (score = weighted sum of dimension subscores)", ranked.round(3).to_string(index=False))

        # Write back to the database: the ranking, plus the per-metric detail behind it.
        out = ranked.rename(columns={d: "sub_" + d.lower().replace(" ", "_") for d in dims})
        con.register("ranked_df", out)
        con.execute("create or replace table health_scores as select *, current_timestamp as scored_at from ranked_df")
        detail = z.reset_index().melt(id_vars="repo", var_name="metric", value_name="z_score")
        detail["dimension"] = detail["metric"].map({c: d for c, d, _ in METRICS})
        detail["direction"] = detail["metric"].map({c: ("lower" if s < 0 else "higher") + " is healthier" for c, _, s in METRICS})
        detail["raw_value"] = [inputs.loc[r, m] for r, m in zip(detail["repo"], detail["metric"])]
        con.register("detail_df", detail)
        con.execute("create or replace table health_metric_scores as select * from detail_df")
        log.info("Wrote tables health_scores and health_metric_scores to packages.duckdb")
    finally:
        con.close()
    return ranked
