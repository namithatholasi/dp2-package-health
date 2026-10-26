"""Task 6 helpers: three multi-dimensional PNG plots, one consistent color per repo."""

import duckdb
import matplotlib

matplotlib.use("Agg")  # no display needed
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np

from .config import DB_PATH, PLOT_DIR, REPO_COLORS


def _connect():
    con = duckdb.connect(str(DB_PATH), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    return con


def dimension_profile(con) -> str:
    """Radar chart: every scored dimension for all repos, legend ordered by rank."""
    scores = con.execute("select * from health_scores order by rank").df()
    dim_cols = [c for c in scores.columns if c.startswith("sub_")]
    labels = [c[4:].replace("_", " ").title() for c in dim_cols]
    angles = np.linspace(0, 2 * np.pi, len(dim_cols), endpoint=False).tolist()
    angles += angles[:1]

    fig, ax = plt.subplots(figsize=(9, 8), subplot_kw={"polar": True})
    for _, row in scores.iterrows():
        values = row[dim_cols].astype(float).tolist()
        values += values[:1]
        color = REPO_COLORS[row["repo"]]
        label = f"#{row['rank']}  {row['repo']}  (score {row['score']:+.2f})"
        ax.plot(angles, values, color=color, linewidth=2.2, label=label)
        ax.fill(angles, values, color=color, alpha=0.12)
    ax.set_xticks(angles[:-1])
    ax.set_xticklabels(labels, fontsize=11)
    ax.set_ylim(-2, 2)
    ax.set_yticks([-1.5, -0.75, 0, 0.75, 1.5])
    ax.set_yticklabels(["-1.5", "-0.75", "0 (avg)", "+0.75", "+1.5"], fontsize=8, color="#555")
    ax.set_title(
        "Health profile by dimension (subscore = mean z-score, + is healthier)\nLegend ordered healthiest to least healthy",
        fontsize=12,
        pad=24,
    )
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.06), ncol=1, frameon=False, fontsize=10)
    path = PLOT_DIR / "1_dimension_profile.png"
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return str(path)


def monthly_trends(con) -> str:
    """Small multiples from mart_repo_monthly: one panel per metric, one line per repo."""
    monthly = con.execute("select * from mart_repo_monthly where not is_partial_month order by repo, month").df()
    panels = [
        ("prs_opened", "PRs opened", "PRs / month", False),
        ("prs_merged", "PRs merged", "PRs / month", False),
        ("merge_ratio", "Merge ratio (merged / resolved)", "share of resolved PRs", False),
        ("median_first_review_hours", "Median time to first review", "hours (log scale)", True),
        ("commits", "Commits", "commits / month", False),
        ("active_contributors", "Active PR authors (non-bot)", "people / month", False),
        ("open_prs", "Open PRs at month end (created since 2024)", "open PRs", False),
        ("releases", "Releases", "releases / month", False),
    ]
    fig, axes = plt.subplots(2, 4, figsize=(20, 8.5), sharex=True)
    for ax, (col, title, unit, log_y) in zip(axes.flat, panels):
        for repo, g in monthly.groupby("repo"):
            ax.plot(g["month"], g[col], color=REPO_COLORS[repo], linewidth=1.8, label=repo)
        ax.set_title(title, fontsize=11)
        ax.set_ylabel(unit)
        if log_y:
            ax.set_yscale("log")
        ax.grid(alpha=0.3)
        ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
        ax.tick_params(axis="x", rotation=30)
    for ax in axes[-1]:
        ax.set_xlabel("month")
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, frameon=False, bbox_to_anchor=(0.5, 0.955))
    fig.suptitle("Monthly activity, January 2024 through the last complete month", fontsize=14, y=0.995)
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    path = PLOT_DIR / "2_monthly_trends.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return str(path)


def relationship(con) -> str:
    """Bubble chart: x = review speed, y = merge ratio, size = contributors, color = repo (one dot per month)."""
    monthly = con.execute(
        """select * from mart_repo_monthly
           where not is_partial_month and median_first_review_hours is not null and merge_ratio is not null"""
    ).df()
    overall = con.execute("select * from mart_health_inputs").df()

    fig, ax = plt.subplots(figsize=(11, 7.5))
    size_scale = 300 / max(1, monthly["active_contributors"].max())
    for repo, g in monthly.groupby("repo"):
        ax.scatter(
            g["median_first_review_hours"],
            g["merge_ratio"] * 100,
            s=g["active_contributors"] * size_scale + 10,
            color=REPO_COLORS[repo],
            alpha=0.45,
            edgecolor="white",
            linewidth=0.6,
            label=f"{repo} (one dot per month)",
        )
    for _, r in overall.iterrows():
        ax.scatter(
            r["median_hours_to_first_review"], r["merge_rate"] * 100, marker="X", s=220,
            color=REPO_COLORS[r["repo"]], edgecolor="black", linewidth=1.2, zorder=5,
        )
        ax.annotate(f"{r['repo']} overall", (r["median_hours_to_first_review"], r["merge_rate"] * 100),
                    textcoords="offset points", xytext=(10, 6), fontsize=9, weight="bold")
    ax.set_xscale("log")
    ax.set_xlabel("Median hours to first review (log scale) - faster is to the left")
    ax.set_ylabel("Merge ratio: merged / (merged + closed unmerged), %")
    ax.set_title("Review speed vs. merge ratio by month\nBubble size = active non-bot PR authors that month; X = whole-window value")
    ax.grid(alpha=0.3, which="both")
    for n in (10, 30):
        ax.scatter([], [], s=n * size_scale + 10, color="gray", alpha=0.45, label=f"{n} active authors")
    ax.legend(loc="lower left", frameon=True, fontsize=9, labelspacing=1.2)
    fig.tight_layout()
    path = PLOT_DIR / "3_review_speed_vs_merge_ratio.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return str(path)


def make_all() -> list:
    PLOT_DIR.mkdir(exist_ok=True)
    con = _connect()
    try:
        return [dimension_profile(con), monthly_trends(con), relationship(con)]
    finally:
        con.close()
