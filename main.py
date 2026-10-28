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

# =============================================================================
# HOW THIS FILE IS ORGANIZED
#   main.py is the "manager". It lists the 6 jobs (tasks) and runs them in order.
#   The detailed work for each job lives in a helper file in the pipeline/ folder.
#   main.py says WHAT happens and in WHAT ORDER; the helper files say HOW.
# =============================================================================

# ---- IMPORTS: get the tools out of the toolbox -------------------------------
# Built-in Python tools:
#   json       -> read dbt's results file (it's JSON)
#   os         -> force-quit the program if Ctrl-C shutdown hangs
#   shutil     -> find where the dbt program is installed
#   signal     -> notice when you press Ctrl-C
#   subprocess -> start dbt as a separate program
#   sys        -> read what you typed after "python main.py" (deploy / --graphql)
#   threading  -> the 15-second force-quit timer
#   time       -> measure how long the download took
#   Path       -> build file paths
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

# Prefect: the tool that runs the pipeline.
#   flow / task         -> labels that turn a function into the main flow or a step
#   exponential_backoff -> wait longer and longer between retries (30s, 60s, 120s)
from prefect import flow, task
from prefect.tasks import exponential_backoff

# My own helper files (in the pipeline/ folder). Each one does the real work for a task.
#   extract  -> Task 1 (download)        load     -> Task 2 (store in the database)
#   validate -> Task 4 (double-check)    scoring  -> Task 5 (score + rank)
#   plotting -> Task 6 (charts)
from pipeline import extract, load, plotting, scoring, validate
# REPOS = the 3 projects (scikit-learn, dask, plotly.py); PROJECT_DIR = this project's folder
from pipeline.config import PROJECT_DIR, REPOS
# STOP = the shared "stop" flag for Ctrl-C
# get_session = the ONE shared connection to GitHub (rate limiter + request counter)
# retry_unless_permanent = rule that says "don't retry errors that can't be fixed"
from pipeline.api_client import STOP, get_session, retry_unless_permanent
# TaskLogger = writes every message to Prefect AND to the task's own log file in logs/
# WHY: the assignment requires each task to log through Prefect AND to its own file.
from pipeline.logs import TaskLogger


# =============================================================================
# TASK 1: EXTRACT (download from GitHub)
# =============================================================================

# ---- Helper task: download ONE project ---------------------------------------
# WHAT: a small Prefect task that downloads everything for one repo
#       (commits, PRs, reviews, releases). It's called once per repo.
# retries=3                -> if it fails, Prefect tries again up to 3 more times
# exponential_backoff(30)  -> waits 30s, then 60s, then 120s between tries
# retry_condition_fn       -> does NOT retry permanent errors (e.g. a wrong token)
# WHY: GitHub sometimes has short hiccups, so retrying saves the run. Waiting longer
#      each time gives GitHub time to recover. A wrong token will always be wrong,
#      so retrying it just wastes time. A retry is cheap because pages already
#      saved to disk are skipped (it resumes, it doesn't start over).
# WHY ONE TASK PER REPO: so the 3 repos can download at the same time, and if one
#      fails, only that repo is retried - the other two aren't restarted.
@task(
    name="extract-repo",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=30),  # 30s, 60s, 120s
    retry_condition_fn=retry_unless_permanent,  # no point retrying a bad token or a 404
)
def extract_repo(repo: str, watermarks: dict, ingest: str) -> dict:
    """Helper task, one per repo, run concurrently. A retry resumes from the pages on disk."""
    log = TaskLogger("task1_extract")
    # Hand the real work to pipeline/extract.py, using the shared GitHub connection
    return extract.extract_repo(get_session(log.info), repo, watermarks, log, ingest)


# ---- Task 1: download all 3 projects ------------------------------------------
@task(name="1-extract-github")
def extract_github(ingest: str = "rest") -> dict:
    log = TaskLogger("task1_extract")   # log to Prefect + logs/task1_extract.log
    started = time.time()               # start a timer so we can report how long it took

    # STEP 1: "Did the last run finish?"
    #   No _LOADED file -> last run stopped early -> RESUME (keep saved pages, skip them)
    #   _LOADED file    -> last run finished      -> clear old pages and start this run
    # WHY: a crash or Ctrl-C never means starting over.
    mode = extract.prepare_raw_dir()

    # STEP 2: "What do I already have?"
    #   A WATERMARK = the newest date already in the database.
    #   If watermarks exist -> INCREMENTAL run: only ask GitHub for things newer than that.
    # WHY: full run = 6,544 requests (~45 min); incremental run = 15 requests (seconds).
    watermarks = extract.read_watermarks()

    # Write down which mode we're in (shows up in the log)
    # WHY: the assignment asks for log proof of an interrupted run, its resumed run,
    #      and full vs. incremental runs - these lines are that proof.
    log.info(f"Start mode -> {mode}")
    log.info(f"Ingestion mode -> {ingest.upper()} for pull requests and reviews")
    log.info(
        "Request window -> "
        + ("INCREMENTAL: only records updated since the _load_state watermarks" if watermarks else "FULL: since 2024-01-01")
    )

    # STEP 3: Open ONE connection to GitHub that all 3 downloads share.
    #   It contains the RATE LIMITER (naps before hitting GitHub's limit)
    #   and the ODOMETER (counts every request).
    # WHY ONE: GitHub allows 5,000 requests per hour for my whole token, not per project.
    #   With one shared counter, the 3 downloads together never go over
    #   (like one family phone plan with one shared count).
    session = get_session(log.info, fresh=True)  # one shared rate limiter + odometer for this run

    # STEP 4: Start all 3 downloads AT THE SAME TIME (concurrent fetching).
    #   .submit() = "start this in the background, don't wait"
    # WHY: faster than one after another (and it's an extended-credit item).
    futures = [extract_repo.submit(repo, watermarks, ingest) for repo in REPOS]

    # STEP 5: Wait until all 3 downloads are finished.
    #   .result() = "wait for it to finish and give me what it returned"
    results = {repo: f.result() for repo, f in zip(REPOS, futures)}

    # STEP 6: Write down the ODOMETER: how many requests were made, per project.
    # WHY: it's an extended-credit item, and it PROVES the savings:
    #      6,544 requests (full REST) vs 15 (incremental) vs 263 (GraphQL).
    log.block("API odometer: requests this run by repo and endpoint", session.odometer.summary())

    # Work out how long it took and how long we napped for the rate limit, then log it.
    # WHY: the README must report the runtime, and REST vs. GraphQL runtimes are compared
    #      for the GraphQL extended item (45.6 min vs 4.3 min). The nap time shows the
    #      rate limiter actually waited instead of going over GitHub's limit.
    # (This is the "Extract finished: 6544 requests in 45.6 min" line in the log.)
    minutes = (time.time() - started) / 60
    slept = (session.limiter.seconds_slept + session.gql_limiter.seconds_slept) / 60
    run_kind = "incremental" if watermarks else "full"
    log.info(
        f"Extract finished ({ingest.upper()} mode, {run_kind} run): {session.odometer.total} requests "
        f"in {minutes:.1f} min ({slept:.1f} min sleeping for rate-limit resets)"
        + (f"; GraphQL points used: {session.gql_points_used}" if ingest == "graphql" else "")
    )

    # Hand the totals back to the flow so it can print them at the end
    return {"requests": session.odometer.total, "incremental": bool(watermarks), "ingest": ingest,
            "minutes": round(minutes, 1), "results": results}


# =============================================================================
# TASK 2: LOAD (put the saved files into the database)
# =============================================================================
# WHAT: reads every saved JSON page and puts each item (one commit, one PR...)
#       as one row in DuckDB tables like raw_commits. The real work is in
#       pipeline/load.py (see upsert() and load_all()).
# KEY DECISION - "INSERT OR REPLACE" (an UPSERT):
#   each row has an ID = (repo, id). If that ID is already there -> REPLACE it;
#   if it's new -> ADD it.
# WHY: the same PR can be downloaded twice. A normal "add" would create duplicates
#      and count things twice. With upsert, loading twice gives the same result
#      (IDEMPOTENT). load_all() loads twice on purpose and checks the counts match.
#      Only after everything loads does it write the _LOADED file.
#      WHY LAST: if loading crashed halfway, a missing _LOADED file tells the next run
#      to KEEP the saved pages instead of deleting files not yet in the database.
@task(name="2-load-duckdb")
def load_duckdb() -> dict:
    log = TaskLogger("task2_load")   # log to Prefect + logs/task2_load.log
    return load.load_all(log)


# =============================================================================
# TASK 3: DBT BUILD (clean the data + run the 41 tests)
# =============================================================================
@task(name="3-dbt-build")
def dbt_build() -> int:
    """Run `dbt build` (models + tests). Any failed model or test fails the flow.

    dbt runs in its own process so its DuckDB connection is fully closed before
    Task 4 opens the database (DuckDB allows one writer process at a time).
    """
    log = TaskLogger("task3_dbt")   # log to Prefect + logs/task3_dbt.log

    # Find where the dbt program is installed on this computer
    dbt = shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))

    # Run "dbt build" as a SEPARATE PROGRAM (like typing it in the terminal yourself).
    #   "build" = run all 8 SQL models (clean + summary tables) AND all 41 tests
    #   --log-path = save dbt's own log in logs/dbt/
    #                (WHY: the assignment says dbt's own log must be saved too)
    #   --no-use-colors = plain text output (WHY: color codes look like garbage in log files)
    #   capture_output=True = catch everything dbt prints so we can log it
    # WHY A SEPARATE PROGRAM: the database file can only be written by ONE program at a
    #   time. When dbt ran inside this Python program, it kept the database open, and
    #   Task 4 got a "file in use" error. A separate program fully quits when it's done,
    #   which always releases the database for Task 4.
    proc = subprocess.run(
        [dbt, "--no-use-colors", "--log-path", str(PROJECT_DIR / "logs" / "dbt"),
         "build", "--project-dir", str(PROJECT_DIR), "--profiles-dir", str(PROJECT_DIR)],
        cwd=PROJECT_DIR, capture_output=True, text=True,
    )
    # Copy dbt's printout into my log
    log.block("dbt build output:", proc.stdout.strip() + ("\n" + proc.stderr.strip() if proc.stderr.strip() else ""))

    # Read dbt's "report card" (run_results.json) and list anything that did NOT pass
    # WHY: so the log names EACH model and test with pass/fail - the assignment wants the
    #      test results (including my 2 custom tests) printed to screen and to the log.
    results_file = PROJECT_DIR / "target" / "run_results.json"
    results = json.loads(results_file.read_text())["results"] if results_file.exists() else []
    failed = [r for r in results if r["status"] not in ("success", "pass")]

    # Log one line per model and test, e.g. "test   PASS    assert_pr_closed_after_created"
    for r in results:
        kind, name = r["unique_id"].split(".")[0], r["unique_id"].split(".")[2]
        extra = f" ({r['failures']} failing rows)" if r.get("failures") else ""
        (log.error if r in failed else log.info)(f"{kind:<6} {r['status'].upper():<7} {name}{extra}")
    log.info(f"dbt build: {len(results)} nodes, {len(failed)} failed (dbt's own log: logs/dbt/dbt.log)")

    # If anything failed -> raise an error, which STOPS THE WHOLE FLOW.
    # WHY: a failed test means the data is broken (e.g. a PR "closed before it was
    #      created"). Scoring broken data would give a wrong ranking, so we stop.
    if proc.returncode != 0 or failed:
        raise RuntimeError(f"dbt build failed (exit {proc.returncode}, {len(failed)} failing node(s))")
    return len(results)


# =============================================================================
# TASK 4: VALIDATE (double-check the data in plain Python - no dbt)
# =============================================================================
# WHAT (in pipeline/validate.py):
#   1. Nothing got lost: counts match from files -> database -> cleaned tables,
#      and every project has commits in every complete month.
#   2. Outliers: flags values above Q3 + 3 x IQR (per project) - e.g. a PR that took 777 days.
#   3. Statistics: median and 90th percentile of time to first review and time to merge.
# WHY:
#   - plain Python because the assignment says Task 4 must not use dbt
#   - outliers are KEPT: a very slow PR is a real slow review, which is what we measure
#   - MEDIAN, not average: one 777-day PR would pull an average way up;
#     the median shows what's typical
@task(name="4-validate-data")
def validate_data() -> dict:
    log = TaskLogger("task4_validate")   # log to Prefect + logs/task4_validate.log
    return validate.run_validation(log)


# =============================================================================
# TASK 5: SCORE (rank the projects from healthiest to least healthy)
# =============================================================================
# WHAT (in pipeline/scoring.py, lines ~19-45 list the metrics and weights):
#   1. Read the 12 metrics for each project (review speed, merge rate, stale PRs...)
#   2. Turn each into a Z-SCORE: "how far above/below the 3-project average"
#      (+ always means healthier; "lower is better" metrics get their sign flipped)
#   3. Average them into 6 categories
#   4. Combine with weights: Responsiveness 25%, Throughput 20%, Backlog 15%,
#      Activity trend 15%, Contributor base 15%, Release cadence 10%
#   5. Rank, and save the result to the database (table: health_scores)
# WHY:
#   - z-scores: the metrics are in different units (hours, %, % per month),
#     so they can't be added directly; z-scores put them on one scale
#   - only rates/percentages/trends, never raw totals: scikit-learn is ~5x bigger
#     and would win just for its size
#   - responsiveness counts most: slow reviews are the first sign a project is dying
#   - releases count least: release timing is mostly a project's own policy choice
#
# THE 12 METRICS (full explanations next to the METRICS list in pipeline/scoring.py)
#   1. RESPONSIVENESS (25%) - "Does anyone answer contributors?"
#        - median hours to first review ............ lower is better
#        - % of PRs reviewed within 7 days ......... higher is better
#        - % of merged PRs with an approval ........ higher is better
#   2. THROUGHPUT (20%) - "Does work get accepted?"
#        - merge rate (accepted / finished PRs) .... higher is better
#        - median hours to merge ................... lower is better
#   3. BACKLOG (15%) - "Are PRs piling up?"
#        - % of open PRs stale for 180+ days ....... lower is better
#        - growth of open PRs, last 12 months ...... lower is better
#   4. ACTIVITY TREND (15%) - "Growing or shrinking?"
#        - commit trend (% per month) .............. higher is better
#   5. CONTRIBUTOR BASE (15%) - "Does it depend on a few people?"
#        - contributor trend (% per month) ......... higher is better
#        - share of work by the top 5 authors ...... lower is better
#   6. RELEASE CADENCE (10%) - "Do users get new versions?"
#        - releases per year ....................... higher is better
#        - how irregular the release gaps are ...... lower is better
# RESULT: scikit-learn #1, plotly.py #2, dask #3
@task(name="5-score-health")
def score_health() -> list:
    log = TaskLogger("task5_score")   # log to Prefect + logs/task5_score.log
    ranked = scoring.score(log)
    # Return just the project names, healthiest first
    return ranked["repo"].tolist()


# =============================================================================
# TASK 6: PLOTS (draw the 3 charts)
# =============================================================================
# WHAT (in pipeline/plotting.py): saves 3 PNGs to plots/
#   1. radar chart of the 6 category scores (legend in rank order)
#   2. monthly trends (8 small line charts)
#   3. bubble chart: review speed vs. merge ratio, bubble size = contributors
# WHY: same color per project in every chart (required); the unfinished current
#      month is left out so it doesn't look like a sudden drop.
@task(name="6-make-plots")
def make_plots() -> list:
    log = TaskLogger("task6_plots")   # log to Prefect + logs/task6_plots.log
    paths = plotting.make_all()
    for p in paths:
        log.info(f"Saved {p}")        # write where each chart was saved
    return paths


# =============================================================================
# THE FLOW (the "manager" that runs the 6 tasks in order)
# =============================================================================
# @flow marks this as the ONE main Prefect flow (the assignment requires exactly one).
# Its name starts with my computing ID (cku5zp).
#   WHY: the professor required it, so staff can find my runs on the shared server.
# log_prints=True -> anything print()-ed also shows up in Prefect's logs.
#   WHY: so the final odometer count and ranking appear in the Prefect UI, not just my terminal.
@flow(name="cku5zp-package-health-flow", log_prints=True)
def package_health_flow(ingest: str = "rest") -> dict:
    """ingest = "rest" (default) or "graphql": how pull requests and reviews are fetched."""
    # The `ingest` setting picks how PRs + reviews are downloaded: "rest" or "graphql".
    # WHY A SETTING: one flow can do both, so I could compare REST vs. GraphQL
    #      (required for the GraphQL extended item). REST is the default because the core
    #      assignment is written around the REST endpoints; GraphQL is the bonus.
    # Safety check: the download method must be "rest" or "graphql"
    # WHY: a typo like "grapql" should stop immediately with a clear message,
    #      not quietly run the wrong way.
    if ingest not in ("rest", "graphql"):
        raise ValueError(f"ingest must be 'rest' or 'graphql', got {ingest!r}")

    # THE 6 TASKS, IN ORDER: download -> store -> clean/test -> check -> score -> charts
    # WHY IN ORDER: each step needs the previous step's output.
    # If any task raises an error, Python stops here and the later tasks don't run,
    # so bad data never gets scored.
    extracted = extract_github(ingest)   # Task 1
    load_duckdb()                        # Task 2
    dbt_build()                          # Task 3
    validate_data()                      # Task 4
    ranking = score_health()             # Task 5
    plots = make_plots()                 # Task 6

    # Print the request count (the odometer) and the final ranking
    print(f"API odometer: {extracted['requests']} GitHub requests this flow run "
          f"({ingest.upper()} mode, {'incremental' if extracted['incremental'] else 'full'} run, "
          f"extract took {extracted['minutes']} min)")
    print(f"Final ranking (healthiest first): {ranking}")
    return {"requests": extracted["requests"], "ranking": ranking, "plots": plots}


# =============================================================================
# DEPLOYMENT (run automatically on the class Prefect server every month)
# =============================================================================
# Only runs when you type:  python main.py deploy
def deploy() -> None:
    """Extended item: monthly deployment on the SDS Prefect server (see DEPLOYMENTS.md)."""
    from prefect.blocks.system import Secret
    from prefect.runner.storage import GitRepository
    from prefect.schedules import Cron

    package_health_flow.from_source(
        # WHERE THE CODE IS: my private GitHub repo. The server logs in with my token,
        # which is stored in a Prefect SECRET BLOCK called "cku5zp-pat".
        # WHY: the token is never written in the code, so it stays private.
        source=GitRepository(
            url="https://github.com/namithatholasi/dp2-package-health.git",
            branch="main",
            credentials={"access_token": Secret.load("cku5zp-pat")},
        ),
        # Which function to start: the flow in main.py
        entrypoint="main.py:package_health_flow",
    ).deploy(
        name="cku5zp-deployment",
        work_pool_name="uvasds-k8s-pool",   # the class's machines that run the code
        # CRON SCHEDULE: midnight (Eastern) on the 28th of every month
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        # Scheduled runs use GraphQL.
        # WHY: each scheduled run starts in a brand-new container with no saved data,
        #      so it must download everything. GraphQL = 263 requests (~4 min)
        #      instead of REST's 6,544 (~45 min).
        parameters={"ingest": "graphql"},
        job_variables={
            # CPU and memory settings given by the professor
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
            # Tell the server which packages to install (dbt, duckdb, ...), read from
            # requirements.txt. WHY: the server doesn't have dbt by default, so
            # without this the run would fail with "module not found".
            "env": {"EXTRA_PIP_PACKAGES": " ".join(
                line.strip() for line in (PROJECT_DIR / "requirements.txt").read_text().splitlines()
                if line.strip() and not line.startswith(("#", "prefect"))
            )},
        },
    )


# =============================================================================
# CTRL-C HANDLER (the emergency stop button)
# =============================================================================
# Runs when you press Ctrl-C.
# WHY: without it, the 3 background downloads kept running after Ctrl-C.
#      Stopping is safe because each page is saved whole or not at all
#      (written to a temp file, then renamed), so the next run resumes cleanly.
def _on_ctrl_c(signum, frame):
    """Ctrl-C: tell the fetch threads to stop, then interrupt the flow as usual.

    Pages are written atomically (temp file + rename), so stopping at any moment is
    safe. If Prefect's shutdown hangs, a watchdog exits the process after 15 seconds.
    """
    STOP.set()   # raise the shared "stop" flag -> all 3 downloads stop right away
    # Put Ctrl-C back to normal. WHY: if you press Ctrl-C a 2nd time, it works the usual way.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    # Safety net: if the program still hasn't quit after 15 seconds, force-quit it
    # WHY: in testing, Prefect's own shutdown sometimes hung; this guarantees Ctrl-C works.
    watchdog = threading.Timer(15, lambda: (print("Interrupted; exiting.", flush=True), os._exit(130)))
    watchdog.daemon = True
    watchdog.start()
    raise KeyboardInterrupt   # tell Python and Prefect to stop


# =============================================================================
# ENTRY POINT (the "on" switch: what happens when you type a command)
# =============================================================================
#   python main.py            -> run the flow, downloading with REST
#   python main.py --graphql  -> run the flow, downloading with GraphQL
#   python main.py deploy     -> set up the monthly deployment
# The `if __name__ == "__main__"` check means this only runs when you start the file
# yourself. WHY: the class server IMPORTS this file to run the flow, and this check
# stops that import from accidentally starting a run or a deployment.
if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "deploy":
        deploy()
    else:
        signal.signal(signal.SIGINT, _on_ctrl_c)   # turn on the Ctrl-C stop button
        package_health_flow(ingest="graphql" if "--graphql" in sys.argv else "rest")
