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

# (column in mart_health_inputs, dimension, direction: +1 higher is healthier / -1 lower is healthier)
METRICS = [
    ("median_hours_to_first_review", "Responsiveness", -1),
    ("pct_reviewed_within_7d", "Responsiveness", +1),
    ("pct_merged_with_approval", "Responsiveness", +1),
    ("merge_rate", "Throughput", +1),
    ("median_hours_to_merge", "Throughput", -1),
    ("pct_open_stale", "Backlog", -1),
    ("open_backlog_trend_pct", "Backlog", -1),
    ("commit_trend_pct", "Activity trend", +1),
    ("contributor_trend_pct", "Contributor base", +1),
    ("top5_author_share", "Contributor base", -1),
    ("releases_per_year", "Release cadence", +1),
    ("release_gap_cv", "Release cadence", -1),
]

# Why these weights (see README): responsiveness is the clearest signal that maintainers
# are present; throughput and backlog show whether contributions actually get resolved;
# trend and contributor breadth show sustainability; release cadence matters to users but
# varies most by project policy, so it counts least.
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
