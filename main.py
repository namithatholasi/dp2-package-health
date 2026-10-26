"""DS 3022 Data Project 2 - Open Source Package Health (Package Set B).

One Prefect flow, six core tasks:
    1 extract_github   GitHub API -> data/raw/*.json  (repos fetched concurrently;
                       PRs + reviews via REST by default, or GraphQL with --graphql)
    2 load_duckdb      data/raw/*.json -> raw_* tables in packages.duckdb
    3 dbt_build        staging, fact, and mart models + tests (only place dbt runs)
    4 validate_data    Python checks: completeness, outliers, descriptive statistics
    5 score_health     composite health score + ranking, written back to DuckDB
    6 make_plots       three PNGs in plots/

Run:  export GITHUB_TOKEN=<your PAT>;  python main.py            (REST)
                                          python main.py --graphql  (GraphQL for PRs + reviews)
      python main.py deploy    register the monthly Prefect deployment
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from prefect import flow, task
from prefect.tasks import exponential_backoff

from pipeline import extract, load, plotting, scoring, validate
from pipeline.config import PROJECT_DIR, REPOS
from pipeline.api_client import STOP, get_session, retry_unless_permanent
from pipeline.logs import TaskLogger


# ---------------------------------------------------------------- Task 1: Extract
@task(
    name="extract-repo",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=30),  # 30s, 60s, 120s
    retry_condition_fn=retry_unless_permanent,  # no point retrying a bad token or a 404
)
def extract_repo(repo: str, watermarks: dict, ingest: str) -> dict:
    """Helper task, one per repo, run concurrently. A retry resumes from the pages on disk."""
    log = TaskLogger("task1_extract")
    return extract.extract_repo(get_session(log.info), repo, watermarks, log, ingest)


@task(name="1-extract-github")
def extract_github(ingest: str = "rest") -> dict:
    log = TaskLogger("task1_extract")
    started = time.time()
    mode = extract.prepare_raw_dir()
    watermarks = extract.read_watermarks()
    log.info(f"Start mode -> {mode}")
    log.info(f"Ingestion mode -> {ingest.upper()} for pull requests and reviews")
    log.info(
        "Request window -> "
        + ("INCREMENTAL: only records updated since the _load_state watermarks" if watermarks else "FULL: since 2024-01-01")
    )
    session = get_session(log.info, fresh=True)  # one shared rate limiter + odometer for this run

    # Concurrent fetching: one helper task per repo, all sharing the same rate limiter.
    futures = [extract_repo.submit(repo, watermarks, ingest) for repo in REPOS]
    results = {repo: f.result() for repo, f in zip(REPOS, futures)}

    log.block("API odometer: requests this run by repo and endpoint", session.odometer.summary())
    minutes = (time.time() - started) / 60
    slept = (session.limiter.seconds_slept + session.gql_limiter.seconds_slept) / 60
    run_kind = "incremental" if watermarks else "full"
    log.info(
        f"Extract finished ({ingest.upper()} mode, {run_kind} run): {session.odometer.total} requests "
        f"in {minutes:.1f} min ({slept:.1f} min sleeping for rate-limit resets)"
        + (f"; GraphQL points used: {session.gql_points_used}" if ingest == "graphql" else "")
    )
    return {"requests": session.odometer.total, "incremental": bool(watermarks), "ingest": ingest,
            "minutes": round(minutes, 1), "results": results}


# ---------------------------------------------------------------- Task 2: Load
@task(name="2-load-duckdb")
def load_duckdb() -> dict:
    log = TaskLogger("task2_load")
    return load.load_all(log)


# ---------------------------------------------------------------- Task 3: dbt
@task(name="3-dbt-build")
def dbt_build() -> int:
    """Run `dbt build` (models + tests). Any failed model or test fails the flow.

    dbt runs in its own process so its DuckDB connection is fully closed before
    Task 4 opens the database (DuckDB allows one writer process at a time).
    """
    log = TaskLogger("task3_dbt")
    dbt = shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))
    proc = subprocess.run(
        [dbt, "--no-use-colors", "--log-path", str(PROJECT_DIR / "logs" / "dbt"),
         "build", "--project-dir", str(PROJECT_DIR), "--profiles-dir", str(PROJECT_DIR)],
        cwd=PROJECT_DIR, capture_output=True, text=True,
    )
    log.block("dbt build output:", proc.stdout.strip() + ("\n" + proc.stderr.strip() if proc.stderr.strip() else ""))

    # Per-node summary from dbt's run_results.json (models, generic tests, singular tests).
    results_file = PROJECT_DIR / "target" / "run_results.json"
    results = json.loads(results_file.read_text())["results"] if results_file.exists() else []
    failed = [r for r in results if r["status"] not in ("success", "pass")]
    for r in results:
        kind, name = r["unique_id"].split(".")[0], r["unique_id"].split(".")[2]
        extra = f" ({r['failures']} failing rows)" if r.get("failures") else ""
        (log.error if r in failed else log.info)(f"{kind:<6} {r['status'].upper():<7} {name}{extra}")
    log.info(f"dbt build: {len(results)} nodes, {len(failed)} failed (dbt's own log: logs/dbt/dbt.log)")
    if proc.returncode != 0 or failed:
        raise RuntimeError(f"dbt build failed (exit {proc.returncode}, {len(failed)} failing node(s))")
    return len(results)


# ---------------------------------------------------------------- Task 4: Validate
@task(name="4-validate-data")
def validate_data() -> dict:
    log = TaskLogger("task4_validate")
    return validate.run_validation(log)


# ---------------------------------------------------------------- Task 5: Model
@task(name="5-score-health")
def score_health() -> list:
    log = TaskLogger("task5_score")
    ranked = scoring.score(log)
    return ranked["repo"].tolist()


# ---------------------------------------------------------------- Task 6: Plot
@task(name="6-make-plots")
def make_plots() -> list:
    log = TaskLogger("task6_plots")
    paths = plotting.make_all()
    for p in paths:
        log.info(f"Saved {p}")
    return paths


# ---------------------------------------------------------------- Flow
@flow(name="cku5zp-package-health-flow", log_prints=True)
def package_health_flow(ingest: str = "rest") -> dict:
    """ingest = "rest" (default) or "graphql": how pull requests and reviews are fetched."""
    if ingest not in ("rest", "graphql"):
        raise ValueError(f"ingest must be 'rest' or 'graphql', got {ingest!r}")
    extracted = extract_github(ingest)
    load_duckdb()
    dbt_build()
    validate_data()
    ranking = score_health()
    plots = make_plots()
    print(f"API odometer: {extracted['requests']} GitHub requests this flow run "
          f"({ingest.upper()} mode, {'incremental' if extracted['incremental'] else 'full'} run, "
          f"extract took {extracted['minutes']} min)")
    print(f"Final ranking (healthiest first): {ranking}")
    return {"requests": extracted["requests"], "ranking": ranking, "plots": plots}


def deploy() -> None:
    """Extended item: monthly deployment on the SDS Prefect server (see DEPLOYMENTS.md)."""
    from prefect.blocks.system import Secret
    from prefect.runner.storage import GitRepository
    from prefect.schedules import Cron

    package_health_flow.from_source(
        source=GitRepository(
            url="https://github.com/namithatholasi/dp2-package-health.git",
            branch="main",
            credentials={"access_token": Secret.load("cku5zp-pat")},
        ),
        entrypoint="main.py:package_health_flow",
    ).deploy(
        name="cku5zp-deployment",
        work_pool_name="uvasds-k8s-pool",
        # runs midnight Eastern on the 28th of every month
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        # Each run starts in a fresh container with no data/ on disk, so GraphQL keeps it to minutes.
        parameters={"ingest": "graphql"},
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
            # The worker image installs these before the flow starts (dbt, duckdb, ...).
            "env": {"EXTRA_PIP_PACKAGES": " ".join(
                line.strip() for line in (PROJECT_DIR / "requirements.txt").read_text().splitlines()
                if line.strip() and not line.startswith(("#", "prefect"))
            )},
        },
    )


def _on_ctrl_c(signum, frame):
    """Ctrl-C: tell the fetch threads to stop, then interrupt the flow as usual.

    Pages are written atomically (temp file + rename), so stopping at any moment is
    safe. If Prefect's shutdown hangs, a watchdog exits the process after 15 seconds.
    """
    STOP.set()
    signal.signal(signal.SIGINT, signal.default_int_handler)
    watchdog = threading.Timer(15, lambda: (print("Interrupted; exiting.", flush=True), os._exit(130)))
    watchdog.daemon = True
    watchdog.start()
    raise KeyboardInterrupt


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "deploy":
        deploy()
    else:
        signal.signal(signal.SIGINT, _on_ctrl_c)
        package_health_flow(ingest="graphql" if "--graphql" in sys.argv else "rest")
