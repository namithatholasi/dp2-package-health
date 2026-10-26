# Open Source Package Health — Data Project 2

**Student:** Namitha Tholasi (`cku5zp`) · **Package set:** B — `scikit-learn/scikit-learn`, `dask/dask`, `plotly/plotly.py`
**Prefect flow:** `cku5zp-package-health-flow` (in `main.py`)

The original assignment text is in [ASSIGNMENT.md](ASSIGNMENT.md); the submission checklist is in [CHECKLIST.md](CHECKLIST.md).

> **TODO before submitting:** sections marked **📋 paste from your run** need log excerpts and numbers from a real run on your machine. Everything else describes the code as written.

---

## Setup and run

Requires Python 3.12+ and a GitHub personal access token (no scopes needed for public repos).

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export GITHUB_TOKEN=ghp_...            # never commit this; GH_PAT also works
# optional: send logs to the class Prefect server
export PREFECT_API_URL=https://sds-prefect.pods.uvarc.io/api

python main.py                          # REST ingestion (default); or: time python main.py
python main.py --graphql                # GraphQL ingestion for pull requests + reviews (extended item)
```

If no environment variable is set, the flow falls back to a Prefect Secret block named `cku5zp-pat`.

**Expected runtime.**
- **REST, full run:** roughly 7,000–7,500 requests (about 7,000 of them are per-PR review calls), which is more than the 5,000/hour limit. Expect about **1.5–2 hours**, including one sleep of up to an hour while the rate limit resets.
- **GraphQL, full run:** a few hundred requests. Expect **a few minutes**.
- **Incremental run, either mode:** a few minutes.
- Tasks 2–6 take under a minute.

**Start over from scratch:** delete `data/` and `packages.duckdb`.

## Repository layout

```
main.py                 the Prefect flow and its six tasks (entry point)
pipeline/               helper modules imported by main.py
  config.py             repos, paths, window start, repo colors
  api_client.py         HTTP client, shared rate limiter, error handling, API odometer
  extract.py            Task 1: pagination, landing files, resume logic
  load.py               Task 2: raw tables, upserts, _load_state, _LOADED
  validate.py           Task 4: completeness checks, outliers, descriptive stats
  scoring.py            Task 5: metrics, weights, z-scores, ranking
  plotting.py           Task 6: the three plots
models/staging/         stg_* models + sources + generic tests (schema.yml)
models/marts/           fct_* and mart_* models + docs/tests (schema.yml)
tests/                  dbt singular tests
plots/                  PNG output (committed)
dbt_project.yml, profiles.yml
```

Generated and gitignored: `data/` (landed JSON), `packages.duckdb`, `logs/` (one log file per task, plus `logs/dbt/dbt.log`), `target/`.

## The flow

| # | Task | What it does |
|---|------|--------------|
| 1 | `1-extract-github` | Pulls commits, pull requests, PR reviews, and releases for all three repos into `data/raw/`. Repos are fetched concurrently by the helper task `extract-repo`. PRs and reviews come from REST by default, or from GraphQL with `--graphql`. |
| 2 | `2-load-duckdb` | Loads every landed page into `raw_*` tables (one row per record), upserting on `(repo, id)`. Then updates `_load_state` and writes `data/raw/_LOADED`. |
| 3 | `3-dbt-build` | Runs `dbt build`: 4 staging models, 2 fact models, 2 marts, and 41 tests. Any failure fails the flow. |
| 4 | `4-validate-data` | Python only. Reconciles files → raw → staging, checks every complete month has commits, flags outliers, prints descriptive stats. |
| 5 | `5-score-health` | Builds the composite score and ranking. Writes `health_scores` and `health_metric_scores` to DuckDB. |
| 6 | `6-make-plots` | Saves three PNGs to `plots/`. |

Each task logs through the Prefect logger **and** to its own file: `logs/task1_extract.log` … `logs/task6_plots.log`. dbt's own log is `logs/dbt/dbt.log`.

---

## Task 1 — Extract

**Endpoints** (per repo): `commits?since=…`, `pulls?state=all&sort=updated&direction=desc`, `pulls/{number}/reviews` (one call per PR created in the window, merged or not), and `releases`. All requests use `per_page=100`.

**Pagination.** The extractor follows the `Link` header's `rel="next"` URL until there is none. Pull requests have no date filter, so it stops paginating once a page's last PR was updated before the cutoff: the window start on a full run, the `_load_state` watermark on an incremental run. Record counts are logged per endpoint per repo.

**Landing files.** There is exactly one file per response page:

```
data/raw/<owner>__<repo>/<endpoint>/page_0001.json
data/raw/<owner>__<repo>/pr_reviews/pr_<number>/page_0001.json
```

Each file holds `repo`, `endpoint`, `url`, `page`, `fetched_at`, the unmodified response under `data`, and `next_url` (the next-page link, or null on the last page). Storing `next_url` is what makes resuming work.

**Primary rate limit** (`pipeline/api_client.py`, `RateLimiter`). Every response updates `X-RateLimit-Remaining` and `X-RateLimit-Reset`. Before each request, if only 25 requests remain, the limiter sleeps until the reset time plus 5 seconds. One limiter is shared by all concurrent threads, and it sleeps while holding its lock, so every thread pauses together.

**Other HTTP errors** (`GitHubSession.get`):
- 403/429 secondary limits: honor `Retry-After`, or back off 60 s × attempt when there is none.
- 403 with `Remaining: 0`: sleep until the reset time.
- 5xx and network errors: exponential backoff.
- If a problem persists past 5 attempts, it raises `TransientHTTPError`. The `extract-repo` task then retries via Prefect (`retries=3`, `retry_delay_seconds=exponential_backoff(30)`).
- A `retry_condition_fn` skips retries for permanent errors (401 bad token, 404), which are raised with the URL and response text as context.
- A 404 on one PR's reviews is logged and skipped, and it is retried on the next run.

**Resume or start fresh** (`extract.prepare_raw_dir`):
- `_LOADED` present: everything on disk is already in DuckDB, so `data/raw/` is deleted. Only records updated since the `_load_state` watermarks are requested (commits `since=` the watermark minus a 3-day overlap, which the upsert dedupes; PRs until the watermark; reviews only for those new or updated PRs; releases in full because there are few).
- No `_LOADED`: the last run was interrupted. Pages on disk are kept and walked in order using their saved `next_url`. Fetching starts at the first page that is missing or unreadable.
- Writes go to a temp file that is then renamed, so a crash can't leave a half-written page. A page that fails to parse anyway is deleted and fetched again.
- A Prefect retry of `extract-repo` also resumes this way, so retries cost almost no quota.
- **Ctrl-C** sets a stop flag that all fetch threads check before every request and sleep. A watchdog ends the process 15 s later if Prefect's shutdown stalls.

**Interrupted run and resumed run** (from `logs/task1_extract.log`). The first full run started at 11:57 and was stopped with Ctrl-C about 2.5 minutes later, with roughly 530 pages on disk. The second run found no `_LOADED` marker, kept those pages, and only fetched what was missing:

```
2026-10-26 11:57:04,348 | INFO    | Start mode -> first run: data/raw/ is empty
      ... Ctrl-C at ~11:59:30 (KeyboardInterrupt; flow marked Crashed) ...
2026-10-26 11:59:45,584 | INFO    | Start mode -> resume: no _LOADED marker, keeping pages already on disk
2026-10-26 12:02:41,134 | INFO    | plotly/plotly.py           commits    records=  2813  pages fetched=    0  skipped (on disk)=   29
2026-10-26 12:02:41,136 | INFO    | plotly/plotly.py           pulls      records=   800  pages fetched=    0  skipped (on disk)=    8
2026-10-26 12:02:41,137 | INFO    | plotly/plotly.py           releases   records=   109  pages fetched=    0  skipped (on disk)=    2
2026-10-26 12:02:41,138 | INFO    | plotly/plotly.py           pr_reviews records=  1581  pages fetched=  422  skipped (on disk)=  249
2026-10-26 12:06:52,576 | INFO    | dask/dask                  commits    records=  1371  pages fetched=    0  skipped (on disk)=   14
2026-10-26 12:06:52,577 | INFO    | dask/dask                  pulls      records=  1400  pages fetched=    0  skipped (on disk)=   14
2026-10-26 12:06:52,578 | INFO    | dask/dask                  releases   records=    44  pages fetched=    0  skipped (on disk)=    1
2026-10-26 12:06:52,579 | INFO    | dask/dask                  pr_reviews records=  1985  pages fetched=  972  skipped (on disk)=  244
2026-10-26 12:45:19,332 | INFO    | scikit-learn/scikit-learn  commits    records=  3333  pages fetched=    0  skipped (on disk)=   34
2026-10-26 12:45:19,333 | INFO    | scikit-learn/scikit-learn  pulls      records=  6300  pages fetched=    0  skipped (on disk)=   63
2026-10-26 12:45:19,334 | INFO    | scikit-learn/scikit-learn  releases   records=    51  pages fetched=    0  skipped (on disk)=    1
2026-10-26 12:45:19,335 | INFO    | scikit-learn/scikit-learn  pr_reviews records= 18176  pages fetched= 5150  skipped (on disk)=   25
2026-10-26 12:45:19,348 | INFO    | Extract finished: 6544 requests in 45.6 min (2.7 min sleeping for rate-limit resets)
```

All commits, PR list, and release pages, plus 518 review pages, came from disk. The resumed run never re-requested them.

## Task 2 — Load

**Raw tables.** `raw_commits`, `raw_pull_requests`, `raw_pr_reviews`, `raw_releases`. Each has the columns `repo`, `id`, `updated_at`, `fetched_at`, `source_file`, `payload JSON`, with `primary key (repo, id)`. Natural keys: commits → `sha`; PRs → `number`; reviews and releases → `id`. `updated_at` is `commit.committer.date` for commits, `updated_at` for PRs, `submitted_at` for reviews, and `published_at` for releases. Every other field stays inside `payload`.

**Idempotent loads.** Records are deduplicated (keeping the latest fetch), then loaded with `INSERT OR REPLACE`. As proof, every run upserts the same files a **second time** and logs both counts. The task fails if the counts differ.

**Incremental loads.** `_load_state` stores one row per repo and endpoint: the newest `updated_at`, the row count, and `loaded_at`. It is updated only after every file has loaded, and then `_LOADED` is written. The next run's Task 1 reads these watermarks.

**Loading twice gives identical counts** (`logs/task2_load.log`). The first block is the full load. The second is the incremental load on top of it, where 300 re-fetched PRs became 1 new row because the other 299 were upserts:

```
-- full run --
raw_commits        files=   77  records in files=  7517  rows before=     0  after load #1=  7517  after load #2 (same files)=  7517
raw_pull_requests  files=   85  records in files=  8500  rows before=     0  after load #1=  8500  after load #2 (same files)=  8500
raw_pr_reviews     files= 7062  records in files= 21742  rows before=     0  after load #1= 21742  after load #2 (same files)= 21742
raw_releases       files=    4  records in files=   204  rows before=     0  after load #1=   204  after load #2 (same files)=   204
-- incremental run --
raw_commits        files=    3  records in files=    37  rows before=  7517  after load #1=  7517  after load #2 (same files)=  7517
raw_pull_requests  files=    3  records in files=   300  rows before=  8500  after load #1=  8501  after load #2 (same files)=  8501
raw_pr_reviews     files=    5  records in files=     1  rows before= 21742  after load #1= 21742  after load #2 (same files)= 21742
raw_releases       files=    4  records in files=   204  rows before=   204  after load #1=   204  after load #2 (same files)=   204
```

**Request counts, full vs. incremental** (REST mode, from the `Extract finished` lines):

| Run | Requests | Extract runtime |
|-----|---------:|--------:|
| Full (resumed after the interrupt) | 6,544 | 45.6 min (2.7 min sleeping for the rate-limit reset) |
| Incremental, run right after | 15 | 0.1 min |

The full-run count covers the resumed run. The roughly 530 requests made before the Ctrl-C landed pages on disk and were not repeated.

The incremental run made one commits page per repo (since the watermark minus a 3-day overlap), one PR page per repo (stopped at the watermark), the release pages, and review calls only for the PRs updated since the last load.

## Task 3 — dbt

- **Staging** (`models/staging/`): one model per raw table. Each one casts timestamps with `::TIMESTAMPTZ`, keeps the latest row per `(repo, id)` using `qualify row_number() … = 1`, and adds an `is_bot` flag. `stg_pr_reviews` drops `PENDING` reviews and `stg_releases` drops drafts.
- **Bot rule:** `is_bot = user.type = 'Bot' OR user.login LIKE '%[bot]'`. It is applied to the PR author, the reviewer, and the commit author. A commit whose email isn't linked to an account has a null author, and its `is_bot` is false.
- **Facts:** `fct_pull_requests` (PRs created on or after 2024-01-01, with every flag and duration from the spec) and `fct_releases` (the gap to the previous release is computed before filtering to the window).
- **Marts:**
  - `mart_repo_monthly`: a month spine (`generate_series`) crossed with the repos, so quiet months show 0.
  - `mart_health_inputs`: one row per repo, holding only rates, shares, medians, and slopes.
- **Run time** is `max(fetched_at)` in `raw_pull_requests`, so rebuilding without new data gives identical results. dbt runs with `TimeZone = UTC`, so month boundaries match GitHub's UTC timestamps.
- **Open PRs:** PRs still open at run time are kept and flagged `is_open`. `merged_at`, `closed_at`, `hours_to_merge`, and `hours_to_close` stay NULL; there are no fake close dates. DuckDB's `median()` ignores NULLs, so time-to-merge medians cover only PRs that actually merged. An open PR still counts toward time to first review if someone reviewed it. Open PRs never reviewed are NULL there too, but they count as **not** reviewed in `pct_reviewed_within_7d`, so slow review still hurts the score.
- **Tests:**
  - Generic: `unique` and `not_null` on every primary key (composite keys such as `repo#number`), `relationships` from `stg_pr_reviews.pr_key` to `stg_pull_requests.pr_key`, and `accepted_values` on PR and review states.
  - Singular: `tests/assert_pr_closed_after_created.sql` and `tests/assert_review_after_pr_created.sql`.
  - Every result is printed and logged in `logs/task3_dbt.log`.
- **Docs:** raw tables are declared as dbt sources, and both `schema.yml` files describe every model and column.

## Task 4 — Validation (Python, no dbt)

- **Completeness.** For each repo and endpoint, every distinct `(repo, id)` in `data/raw/` must exist in the raw table. The raw row count must equal the staging row count plus the rows staging drops on purpose (pending reviews, draft releases). Every complete month must have commits. Any mismatch raises an exception and fails the flow.
- **Outliers.** A value is flagged when it is above **Q3 + 3 × IQR**, computed separately for each repo (Tukey's "far out" fence). This is applied to time to merge (each merged PR) and to weekly commit counts (including zero weeks). Flagged records are listed in the log.
- **Decision: keep them.** Long-lived PRs that finally merged, and burst weeks around releases or migrations, are real behavior, not data errors. Every scored metric is a median, share, or slope, which these few values cannot move much. Capping or dropping them would hide the slow review cycles a health score should notice.
- **Descriptive statistics** (per repo, read from the marts): median and p90 time to first review and time to merge, commits per week, and releases per year.

**📋 paste from your run** (`logs/task4_validate.log`): the "Time to merge: flagged PRs per repo" table, any flagged weeks, and the "Descriptive statistics" table.

```
(paste here)
```

## Task 5 — Health score and ranking

**Metrics** (all read from `mart_health_inputs`):

| Dimension | Metric | Definition | Healthier when |
|---|---|---|---|
| Responsiveness | `median_hours_to_first_review` | Median hours from PR creation to the first review by someone other than the author and not a bot | lower |
| Responsiveness | `pct_reviewed_within_7d` | Share of PRs created 7+ days before run time that got a qualifying review within 7 days (never reviewed = no) | higher |
| Responsiveness | `pct_merged_with_approval` | Share of merged PRs with an approving non-author, non-bot review | higher |
| Throughput | `merge_rate` | merged ÷ (merged + closed unmerged) | higher |
| Throughput | `median_hours_to_merge` | Median hours from creation to merge (merged PRs only) | lower |
| Backlog | `pct_open_stale` | Share of open PRs with no activity in 180+ days | lower |
| Activity trend | `commit_trend_pct` | Slope of monthly commits over complete months, as % of the repo's average month | higher |
| Contributor base | `contributor_trend_pct` | Slope of monthly active (non-bot) PR authors, as % of the repo's average month | higher |
| Contributor base | `top5_author_share` | Share of merged human PRs written by the 5 most prolific authors | lower |
| Release cadence | `releases_per_year` | Releases since 2024-01-01 ÷ (days in window ÷ 365.25) | higher |
| Release cadence | `release_gap_cv` | Coefficient of variation of days between releases (regularity) | lower |

**Size normalization.** No metric is a raw count. Every metric is a median, share, or ratio, or a slope divided by the repo's own average month. A slope in "commits per month" would reward scikit-learn just for being bigger; "% change per month" compares growth fairly. `commits_per_week` is reported in Task 4 but is **not** scored, because it measures volume.

**Trend component.** `commit_trend_pct` and `contributor_trend_pct` are regression slopes over the full window, so they capture the direction of change, not only the current level.

**Scoring model.**
1. Each metric is converted to a z-score across the three repos, and its sign is flipped when lower is healthier, so + always means healthier than the group average.
2. A dimension's subscore is the average of its metrics' z-scores.
3. The composite score is the weighted sum of the subscores.

Z-scores put hours, shares, and slopes on one scale. With only three repos, a z-score keeps information about *how far apart* the repos are, which a plain rank (1/2/3) would throw away.

**Weights and why.**

| Dimension | Weight | Reasoning |
|---|---:|---|
| Responsiveness | 0.25 | The clearest sign that maintainers are present and engaged; unreviewed PRs are the first symptom of a project quietly dying. |
| Throughput | 0.20 | Whether contributions actually get resolved, and how fast. |
| Backlog | 0.15 | A growing pile of stale PRs means maintainers are overwhelmed, even if recent PRs move fast. |
| Activity trend | 0.15 | Direction matters as much as level: a shrinking project is a risk even if it's busy today. |
| Contributor base | 0.15 | Breadth (bus factor) and growth of the people doing the work determine long-term sustainability. |
| Release cadence | 0.10 | Matters to users, but cadence is largely a project policy choice (scheduled vs. as-needed releases), so it counts least. |

**Output.** A ranked table with rank, score, and every dimension subscore is printed and logged in `logs/task5_score.log`. It is written to DuckDB as `health_scores`; per-metric z-scores and raw values go to `health_metric_scores`.

**📋 paste from your run** — the "HEALTH RANKING" table:

```
(paste here)
```

## Task 6 — Plots

All plots use the same color for each repo: scikit-learn orange, dask blue, plotly.py green.

### 1. Dimension profile — `plots/1_dimension_profile.png`
![Dimension profile](plots/1_dimension_profile.png)

A radar chart of the six dimension subscores (z-units, + is healthier, 0 = group average). The legend is ordered from healthiest to least healthy, with each repo's rank and score.

**📋 Interpretation:** (after your real run: which dimensions drive the #1 repo's lead, where each repo is weakest, and whether the ranking hinges on one dimension or many)

### 2. Monthly trends — `plots/2_monthly_trends.png`
![Monthly trends](plots/2_monthly_trends.png)

Small multiples from `mart_repo_monthly`, one panel per metric and one line per repo, from January 2024 through the last complete month. The current partial month is left out so it doesn't look like a drop. Time to first review uses a log scale because it is heavily skewed.

**📋 Interpretation:** (after your real run: volume differences in PRs/commits vs. the size-free panels, any trend up or down, any spikes)

### 3. Relationship plot — `plots/3_review_speed_vs_merge_ratio.png`
![Review speed vs merge ratio](plots/3_review_speed_vs_merge_ratio.png)

Each dot is one repo-month:
- x = median hours to first review (log scale)
- y = merge ratio
- bubble size = active non-bot PR authors that month
- color = repo
- X markers = each repo's whole-window values

**📋 Interpretation:** (after your real run: does faster review go with a higher merge ratio, how much each repo varies month to month, whether busier months — bigger bubbles — are slower or faster)

---

## Extended items

| Item | Status | Where |
|---|---|---|
| Concurrent fetching | ✅ | `extract_github` in `main.py` submits one `extract-repo` task per repo (`.submit`, run in Prefect's thread pool). All three share one `GitHubSession`, so the single `RateLimiter` in `pipeline/api_client.py` keeps total usage under the quota. |
| API odometer | ✅ | `Odometer` in `pipeline/api_client.py` counts every HTTP request, including retries, per repo and endpoint. The total is logged at the end of Task 1 and by the flow (`API odometer: N GitHub requests this flow run`). **Counts:** 6,544 (REST full, resumed), 15 (REST incremental), 263 (GraphQL full). |
| GraphQL ingestion | ✅ | `python main.py --graphql` (details below) |
| Scheduled deployment | ✅ | `python main.py deploy`, on the 28th of each month; see [DEPLOYMENTS.md](DEPLOYMENTS.md) |

### GraphQL ingestion

With `--graphql` (flow parameter `ingest="graphql"`), Task 1 fetches pull requests **and their reviews** with one GraphQL query per 50 PRs, instead of one REST page per 100 PRs plus one REST call per PR. Commits and releases stay on REST.

- **Query:** `PR_QUERY` in `pipeline/extract.py`. It asks for `pullRequests(first: 50, after: $cursor, orderBy: UPDATED_AT DESC)`, and for each PR its number, state, timestamps, author, and `reviews(first: 100)`.
- **Cursor pagination:** follows `pageInfo.endCursor` while `hasNextPage` is true. It stops early once a page's last PR was updated before the cutoff (window start, or the watermark on incremental runs).
- **Point budget:** every query also requests `rateLimit { cost remaining resetAt }`. A separate GraphQL `RateLimiter` (GraphQL has its own 5,000-point hourly budget) is updated from that field and sleeps until `resetAt` when the budget runs low. A `RATE_LIMITED` GraphQL error also sleeps until reset. Other GraphQL errors, such as server-side timeouts, back off and retry. Points used are logged.
- **Landing and resume:** one file per response at `data/raw/<repo>/graphql_pulls/page_0001.json`, holding the unmodified response `data`, the `cursor` it was requested with, and `next_cursor`. Resume walks these pages the same way REST resume walks `next_url`.
- **Same raw tables:** Task 2 turns each GraphQL PR node into a REST-shaped record (`created_at`, `user.login`, …) and each review into a record keyed by `databaseId`, which is the same id REST uses. Both sources upsert into `raw_pull_requests` and `raw_pr_reviews`, so dbt and everything downstream is unchanged. Bots are recognized by `author.__typename = 'Bot'`, because GraphQL logins lack the `[bot]` suffix.
- **Edge case:** a PR with more than 100 reviews has its reviews fetched with REST instead, so nothing is cut off.
- **Check:** in testing, REST and GraphQL runs on the same data produced identical `fct_pull_requests`, `stg_pr_reviews`, and PR/review metrics.

**REST vs. GraphQL** (from `logs/task1_extract.log`). The GraphQL run started from scratch, after deleting `data/` and `packages.duckdb`:

| Ingestion | Run | Requests | Extract runtime |
|---|---|---:|---:|
| REST | full | 6,544 (+~530 before the interrupt) | 45.6 min |
| GraphQL | full | **263** (170 GraphQL points) | **4.3 min** |
| REST | incremental | 15 | 0.1 min |

```
Extract finished: 6544 requests in 45.6 min (2.7 min sleeping for rate-limit resets)
Extract finished (REST mode, incremental run): 15 requests in 0.1 min (0.0 min sleeping for rate-limit resets)
Extract finished (GRAPHQL mode, full run): 263 requests in 4.3 min (0.0 min sleeping for rate-limit resets); GraphQL points used: 170
```

GraphQL needed about **25× fewer requests** and finished **about 10× faster**. Of its 263 requests, 170 were GraphQL queries (50 PRs plus their reviews each). The rest were REST commit and release pages, plus 12 REST review pages for the few PRs with more than 100 reviews.

The two runs loaded **identical** raw tables: 7,517 commits, 8,500 PRs, 21,742 reviews, and 204 releases. They also produced the same final ranking.
