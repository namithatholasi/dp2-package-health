"""Shared settings for the package-health pipeline (Package Set B)."""

import os
from datetime import datetime, timezone
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
LOADED_MARKER = RAW_DIR / "_LOADED"
DB_PATH = PROJECT_DIR / "packages.duckdb"
LOG_DIR = PROJECT_DIR / "logs"
PLOT_DIR = PROJECT_DIR / "plots"

# Package Set B: one large project and two smaller ones.
REPOS = ["scikit-learn/scikit-learn", "dask/dask", "plotly/plotly.py"]

# Fixed analysis window start; the end is "now" on every run.
WINDOW_START = datetime(2024, 1, 1, tzinfo=timezone.utc)
WINDOW_START_ISO = "2024-01-01T00:00:00Z"

# Override only for testing against a mock server; real runs use api.github.com.
API_BASE = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
PER_PAGE = 100

# Keep this many requests in reserve before sleeping until the hourly reset.
RATE_LIMIT_BUFFER = 25

# Name of the optional Prefect Secret block holding the GitHub PAT.
SECRET_BLOCK = "cku5zp-pat"

# Endpoint name -> raw table name (Task 2).
RAW_TABLES = {
    "commits": "raw_commits",
    "pulls": "raw_pull_requests",
    "pr_reviews": "raw_pr_reviews",
    "releases": "raw_releases",
}

# Repo colors, shared by every plot so each repo looks the same everywhere.
REPO_COLORS = {
    "scikit-learn/scikit-learn": "#e07b39",
    "dask/dask": "#3b6fb6",
    "plotly/plotly.py": "#5aa469",
}


def repo_dir(repo: str) -> Path:
    """data/raw/<owner>__<repo>"""
    return RAW_DIR / repo.replace("/", "__")
