# Prefect Deployments

All previous in-class examples of Prefect flows have run (executed) on student laptops, while their logging and output has been visible through the SDS Prefect server https://sds-prefect.pods.uvarc.io/.

However, an advanced feature of Prefect is that it can run scheduled or "detached" flows on the server itself. 

Here's how to set that up and enable it:

## Blocks / Secrets

1. Keep your entire flow script and all related files in a single repository. You will need the repo URL as part of the deployment.
2. Any private ENV variables your script depends on (such as your `GH_PAT`) must first be published to the Prefect Server as "Blocks" (i.e. a feature that can store secret variables you can call within your code).
   1. Go to https://sds-prefect.pods.uvarc.io/v2/blocks
   2. Select "+ New storage block"
   3. Select "Secret" (a generic secret), then "Create"
   4. Give the block a unique **name**, using your computing ID, such as `nem2p-pat` (lowercase letters, numbers, and dashes only). The value should be of the "password" type and contain the actual value of your PAT.
   5. Click "Save".
3. To use a Prefect Block within your flow, use this syntax:

    ```
    from prefect.blocks.system import Secret

    my_secret = Secret.load("nem2p-pat")

    # Access the stored secret in a reusable object
    secret = my_secret.get()
    ```

## Deployments

See the [reference example](https://gist.github.com/nmagee/177f916afefbc7ae5bcfa7e213ca5dd9) for all details and setup, but the crux is found in the `__main__` handler at the bottom:

```
if __name__ == "__main__":
    # runs midnight Eastern on the 28th of every month
    <flow_function_name>.from_source(
        source=GIT_URL,
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        name="package-health",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
        },
    )
```

In the reference example a GitHub Gist repository was used, but any normal GitHub repo will work, using the `https://` prefix with the `.git` suffix.

### Private repositories

If your repo is private, the Prefect worker needs your PAT to clone it. A PAT with no scopes can only read public repositories, so generate a new one that can also read private repositories, and store it in your Secret block in place of the old one:

1. Go to GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** → "Generate new token (classic)".
2. Set an expiration that lasts past the end of the semester (60 days).
3. Check the **`repo`** scope. No other scopes are needed.
4. Copy the token and update the value of your Secret block (e.g. `nem2p-pat`).

A fine-grained token also works if you prefer narrower access: grant it access to your project repository with **Contents: Read-only** permission.

Instead of passing `GIT_URL` as a plain string, wrap it in a `GitRepository` object and pass your Secret block as the credential:

```
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository

# be sure to use your PAT block below
if __name__ == "__main__":
    <flow_function_name>.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("nem2p-pat")},
        ),
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        ...  # same deploy() arguments as above
    )
```

Pass the loaded `Secret` block itself, not `Secret.load(...).get()`. The deployment then stores only a reference to the block, and the worker fetches the token at run time, so the PAT is never written into the deployment's configuration.

The entrypoint should be the filename+primary flow function name, like this:

    main.py:package_health_flow

Keep the following values as written above:

- `WORK_POOL = "uvasds-k8s-pool"`
- `job_variables` and its values

To publish your deployment once written (and the entire code including your GIT_URL is correct and its content up-to-date), run this command from your project, pointing at the flow's entrypoint:

    prefect deploy ./main.py:<flow_function_name> \
        --name nem2p-deployment \
        --pool uvasds-k8s-pool

## Test your deployment

You should see your deployment listed in https://sds-prefect.pods.uvarc.io/v2/deployments

Select it to see details and any previous runs. Use the blue "Run" button in the upper-right to trigger a run, which you can then follow like any other run.

**For this project, trigger your deployment manually once.** The first scheduled run may not fall before the due date, so a manual run from the "Run" button is what you submit. Copy its log into `DEPLOYMENTS.md` along with your deployment command.

See the [NYC-Taxi-Monthly](https://sds-prefect.pods.uvarc.io/v2/deployments/deployment/987975de-1d75-48d3-810e-251d9e077b16?tab=Runs) sample deployment and try running it for yourself.

The savvy BSDS student will recognize that some outputs such as plots will not be available since they are built into the remote environment executing the code. This is okay ;^)

(In production the plots would be copied off to remote storage like S3, etc.)
---

# My deployment (cku5zp)

**Flow:** `main.py:package_health_flow` · **Deployment:** `cku5zp-deployment` · **Pool:** `uvasds-k8s-pool`
**Schedule:** `0 0 28 * *`, America/New_York (midnight on the 28th of every month)

The deployment code is `deploy()` in `main.py`. It clones this private repo using the Secret block `cku5zp-pat`, and the flow also reads the GitHub API token from that block, because there is no `GITHUB_TOKEN` in the worker's environment.

It runs with `ingest="graphql"`: every scheduled run starts in a fresh container with no `data/` folder, so GraphQL keeps the run to minutes instead of hours. The dependencies in `requirements.txt` are passed to the worker through `EXTRA_PIP_PACKAGES`.

## Deployment command

```bash
export PREFECT_API_URL=https://sds-prefect.pods.uvarc.io/api
python main.py deploy
```

## Log of one manually triggered run (from the Prefect UI)

**Run:** `furry-taipan` (flow run `aa9539fb-b68c-4355-9ab8-5d891a8512a2`) · triggered with the **Run → Quick run** button on the deployment page in the SDS Prefect UI, 2026-10-27 12:53 EDT · **Completed** in 4m 28s, 9 task runs

Log downloaded from the run's Logs tab (download button). The per-test RUN/PASS lines of the dbt console output are shortened to its summary; the models, custom tests, and relationship test logged by the flow are kept.

```
2026-10-27 16:53:57.021 | INFO    | Flow run 'furry-taipan' - Worker 'KubernetesWorker 9b5579bd-3a84-4b0b-a05a-28e2a22d6e11' submitting flow run 'aa9539fb-b68c-4355-9ab8-5d891a8512a2'
2026-10-27 16:53:57.214 | INFO    | Flow run 'furry-taipan' - Creating Kubernetes job...
2026-10-27 16:53:57.254 | INFO    | Flow run 'furry-taipan' - Kubernetes job 'furry-taipan-ngdd2' created in namespace 'uvasds-services'
2026-10-27 16:53:57.266 | INFO    | Flow run 'furry-taipan' - Flow run 'furry-taipan' submitted to infrastructure
2026-10-27 16:54:03.264 | INFO    | Flow run 'furry-taipan' - Running 1 deployment pull step(s)
2026-10-27 16:54:03.271 | INFO    | Flow run 'furry-taipan' - Executing deployment step: git_clone
2026-10-27 16:54:04.386 | INFO    | Flow run 'furry-taipan' - Deployment step 'git_clone' completed successfully
2026-10-27 16:54:04.510 | INFO    | Flow run 'furry-taipan' - All deployment steps completed successfully
2026-10-27 16:54:07.989 | INFO    | Flow run 'furry-taipan' - Beginning flow run 'furry-taipan' for flow 'cku5zp-package-health-flow'
2026-10-27 16:54:08.024 | INFO    | Flow run 'furry-taipan' - Start mode -> first run: data/raw/ is empty
2026-10-27 16:54:08.025 | INFO    | Flow run 'furry-taipan' - Ingestion mode -> GRAPHQL for pull requests and reviews
2026-10-27 16:54:08.026 | INFO    | Flow run 'furry-taipan' - Request window -> FULL: since 2024-01-01
2026-10-27 16:54:49.114 | INFO    | Flow run 'furry-taipan' - plotly/plotly.py           commits       records=  2813  pages fetched=   29  skipped (on disk)=    0
2026-10-27 16:54:49.116 | INFO    | Flow run 'furry-taipan' - plotly/plotly.py           releases      records=   109  pages fetched=    2  skipped (on disk)=    0
2026-10-27 16:54:49.117 | INFO    | Flow run 'furry-taipan' - plotly/plotly.py           graphql_pulls records=   800  pages fetched=   16  skipped (on disk)=    0
2026-10-27 16:54:49.118 | INFO    | Flow run 'furry-taipan' - plotly/plotly.py           pr_reviews    records=   109  pages fetched=    2  skipped (on disk)=    0
2026-10-27 16:54:49.120 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:54:58.430 | INFO    | Flow run 'furry-taipan' - dask/dask                  commits       records=  1371  pages fetched=   14  skipped (on disk)=    0
2026-10-27 16:54:58.431 | INFO    | Flow run 'furry-taipan' - dask/dask                  releases      records=    44  pages fetched=    1  skipped (on disk)=    0
2026-10-27 16:54:58.432 | INFO    | Flow run 'furry-taipan' - dask/dask                  graphql_pulls records=  1400  pages fetched=   28  skipped (on disk)=    0
2026-10-27 16:54:58.433 | INFO    | Flow run 'furry-taipan' - dask/dask                  pr_reviews    records=     0  pages fetched=    0  skipped (on disk)=    0
2026-10-27 16:54:58.435 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:16.427 | INFO    | Flow run 'furry-taipan' - scikit-learn/scikit-learn  commits       records=  3336  pages fetched=   34  skipped (on disk)=    0
2026-10-27 16:58:16.429 | INFO    | Flow run 'furry-taipan' - scikit-learn/scikit-learn  releases      records=    51  pages fetched=    1  skipped (on disk)=    0
2026-10-27 16:58:16.430 | INFO    | Flow run 'furry-taipan' - scikit-learn/scikit-learn  graphql_pulls records=  6300  pages fetched=  126  skipped (on disk)=    0
2026-10-27 16:58:16.431 | INFO    | Flow run 'furry-taipan' - scikit-learn/scikit-learn  pr_reviews    records=   605  pages fetched=   10  skipped (on disk)=    0
2026-10-27 16:58:16.434 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:16.440 | INFO    | Flow run 'furry-taipan' - API odometer: requests this run by repo and endpoint
  dask/dask                    commits         14
  dask/dask                    graphql         28
  dask/dask                    releases         1
  plotly/plotly.py             commits         29
  plotly/plotly.py             graphql         16
  plotly/plotly.py             pr_reviews       2
  plotly/plotly.py             releases         2
  scikit-learn/scikit-learn    commits         34
  scikit-learn/scikit-learn    graphql        126
  scikit-learn/scikit-learn    pr_reviews      10
  scikit-learn/scikit-learn    releases         1
  TOTAL                                       263
2026-10-27 16:58:16.441 | INFO    | Flow run 'furry-taipan' - Extract finished (GRAPHQL mode, full run): 263 requests in 4.1 min (0.0 min sleeping for rate-limit resets); GraphQL points used: 170
2026-10-27 16:58:16.444 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:18.124 | INFO    | Flow run 'furry-taipan' - raw_commits        files=   77  records in files=  7520  rows before=     0  after load #1=  7520  after load #2 (same files)=  7520
2026-10-27 16:58:19.534 | INFO    | Flow run 'furry-taipan' - raw_pull_requests  files=  170  records in files=  8500  rows before=     0  after load #1=  8500  after load #2 (same files)=  8500
2026-10-27 16:58:20.329 | INFO    | Flow run 'furry-taipan' - raw_pr_reviews     files=  182  records in files= 21760  rows before=     0  after load #1= 21760  after load #2 (same files)= 21760
2026-10-27 16:58:20.371 | INFO    | Flow run 'furry-taipan' - raw_releases       files=    4  records in files=   204  rows before=     0  after load #1=   204  after load #2 (same files)=   204
2026-10-27 16:58:20.398 | INFO    | Flow run 'furry-taipan' - _load_state after this load:
                     repo   endpoint            max_updated_at  rows_in_table
                dask/dask    commits 2026-09-29 10:11:02+00:00           1371
                dask/dask pr_reviews 2026-09-29 10:10:55+00:00           1985
                dask/dask      pulls 2026-10-27 16:13:56+00:00           1400
                dask/dask   releases 2026-08-24 19:22:50+00:00             44
         plotly/plotly.py    commits 2026-10-23 15:42:25+00:00           2813
         plotly/plotly.py pr_reviews 2026-10-23 15:42:09+00:00           1581
         plotly/plotly.py      pulls 2026-10-27 16:44:58+00:00            800
         plotly/plotly.py   releases 2026-09-15 19:15:12+00:00            109
scikit-learn/scikit-learn    commits 2026-10-27 14:46:33+00:00           3336
scikit-learn/scikit-learn pr_reviews 2026-10-27 16:53:56+00:00          18194
scikit-learn/scikit-learn      pulls 2026-10-27 16:53:56+00:00           6300
scikit-learn/scikit-learn   releases 2026-09-11 09:38:12+00:00             51
2026-10-27 16:58:20.627 | INFO    | Flow run 'furry-taipan' - Wrote marker data/raw/_LOADED
2026-10-27 16:58:20.633 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:31.064 | INFO    | Flow run 'furry-taipan' - dbt build output:
16:58:22  Running with dbt=1.12.6
16:58:23  Registered adapter: duckdb=1.11.0
16:58:23  Unable to do partial parsing because saved manifest not found. Starting full parse.
16:58:27  Found 8 models, 41 data tests, 4 sources, 500 macros
          ... (49 RUN/OK/PASS lines, one per model and test) ...
16:58:27  
16:58:27  Concurrency: 4 threads (target='dev')
16:58:27  
16:58:30  
16:58:30  Finished running 4 table models, 41 data tests, 4 view models in 0 hours 0 minutes and 2.90 seconds (2.90s).
16:58:30  
16:58:30  Completed successfully
16:58:30  
16:58:30  Done. PASS=49 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=49
2026-10-27 16:58:31.070 | INFO    | Flow run 'furry-taipan' - model  SUCCESS stg_pr_reviews
2026-10-27 16:58:31.071 | INFO    | Flow run 'furry-taipan' - model  SUCCESS stg_releases
2026-10-27 16:58:31.072 | INFO    | Flow run 'furry-taipan' - model  SUCCESS stg_pull_requests
2026-10-27 16:58:31.073 | INFO    | Flow run 'furry-taipan' - model  SUCCESS stg_commits
2026-10-27 16:58:31.082 | INFO    | Flow run 'furry-taipan' - test   PASS    assert_pr_closed_after_created
2026-10-27 16:58:31.083 | INFO    | Flow run 'furry-taipan' - test   PASS    assert_review_after_pr_created
2026-10-27 16:58:31.089 | INFO    | Flow run 'furry-taipan' - test   PASS    relationships_stg_pr_reviews_pr_key__pr_key__ref_stg_pull_requests_
2026-10-27 16:58:31.096 | INFO    | Flow run 'furry-taipan' - model  SUCCESS fct_releases
2026-10-27 16:58:31.100 | INFO    | Flow run 'furry-taipan' - model  SUCCESS fct_pull_requests
2026-10-27 16:58:31.107 | INFO    | Flow run 'furry-taipan' - model  SUCCESS mart_repo_monthly
2026-10-27 16:58:31.110 | INFO    | Flow run 'furry-taipan' - model  SUCCESS mart_health_inputs
          ... (remaining generic tests: all PASS) ...
2026-10-27 16:58:31.112 | INFO    | Flow run 'furry-taipan' - dbt build: 49 nodes, 0 failed (dbt's own log: logs/dbt/dbt.log)
2026-10-27 16:58:31.115 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:32.608 | INFO    | Flow run 'furry-taipan' - Completeness: landed files -> raw tables -> staging models
  endpoint                      repo  in_files  raw_rows  stg_rows  dropped_by_rule status
   commits                 dask/dask      1371      1371      1371                0     OK
   commits          plotly/plotly.py      2813      2813      2813                0     OK
   commits scikit-learn/scikit-learn      3336      3336      3336                0     OK
     pulls                 dask/dask      1400      1400      1400                0     OK
     pulls          plotly/plotly.py       800       800       800                0     OK
     pulls scikit-learn/scikit-learn      6300      6300      6300                0     OK
pr_reviews                 dask/dask      1985      1985      1985                0     OK
pr_reviews          plotly/plotly.py      1581      1581      1581                0     OK
pr_reviews scikit-learn/scikit-learn     18194     18194     18194                0     OK
  releases                 dask/dask        44        44        44                0     OK
  releases          plotly/plotly.py       109       109       109                0     OK
  releases scikit-learn/scikit-learn        51        51        51                0     OK
2026-10-27 16:58:32.613 | INFO    | Flow run 'furry-taipan' - Every repo has commits in all 33 complete months of the window
2026-10-27 16:58:32.891 | INFO    | Flow run 'furry-taipan' - Outlier rule: value > Q3 + 3 x IQR, computed separately for each repo
2026-10-27 16:58:32.902 | INFO    | Flow run 'furry-taipan' - Time to merge: flagged PRs per repo
                           flagged  cutoff_days
repo                                           
dask/dask                       73         11.9
plotly/plotly.py                57         39.4
scikit-learn/scikit-learn      368         31.7
2026-10-27 16:58:32.906 | INFO    | Flow run 'furry-taipan' - Time to merge: top 5 flagged PRs per repo
                     repo  number  days_to_merge  cutoff_days  author_is_bot
                dask/dask   10812          215.3         11.9          False
                dask/dask   11118          160.5         11.9          False
                dask/dask   12057          134.0         11.9           True
                dask/dask   12010          118.3         11.9          False
                dask/dask   12002          115.8         11.9          False
         plotly/plotly.py    5232          491.5         39.4          False
         plotly/plotly.py    5311          426.6         39.4          False
         plotly/plotly.py    5262          426.4         39.4          False
         plotly/plotly.py    5310          425.9         39.4          False
         plotly/plotly.py    5285          409.2         39.4          False
scikit-learn/scikit-learn   28464          777.1         31.7          False
scikit-learn/scikit-learn   29026          693.6         31.7          False
scikit-learn/scikit-learn   28760          687.1         31.7          False
scikit-learn/scikit-learn   29532          626.7         31.7          False
scikit-learn/scikit-learn   29499          626.4         31.7          False
2026-10-27 16:58:32.908 | INFO    | Flow run 'furry-taipan' - Weekly commits: flagged weeks
                     repo       week  commits  bot_commits  cutoff
                dask/dask 2024-01-08       77          0.0    42.0
                dask/dask 2024-01-15       75          0.0    42.0
                dask/dask 2024-01-29       45          0.0    42.0
                dask/dask 2024-03-04       43          1.0    42.0
         plotly/plotly.py 2024-10-21       98          0.0    89.0
scikit-learn/scikit-learn 2025-10-06       83          0.0    54.0
2026-10-27 16:58:32.909 | INFO    | Flow run 'furry-taipan' - Decision: KEEP all flagged records. They are real events (long-lived PRs that finally merged, release or migration weeks), and every scored metric uses medians, shares, or slopes that these few values cannot drag far. Dropping them would hide genuine slow review cycles.
2026-10-27 16:58:32.916 | INFO    | Flow run 'furry-taipan' - Descriptive statistics (hours unless noted)
                     repo  review_median_h  review_p90_h  merge_median_h  merge_p90_h  prs_in_window  commits_per_week  releases_per_year
                dask/dask             12.3         211.5            12.3        216.8           1217               9.3               15.6
         plotly/plotly.py             16.1         701.3            40.0       1130.4            672              19.1               10.3
scikit-learn/scikit-learn             12.9         272.1            35.6        839.4           5173              22.7                5.3
2026-10-27 16:58:32.933 | INFO    | Flow run 'furry-taipan' - All completeness checks passed
2026-10-27 16:58:32.936 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:32.970 | INFO    | Flow run 'furry-taipan' - Metric inputs (from mart_health_inputs)
repo                          dask/dask  plotly/plotly.py  scikit-learn/scikit-learn
commits_per_week                  9.311            19.057                     22.656
commit_trend_pct                 -7.462            -1.024                     -0.868
contributor_trend_pct             2.050             2.702                      2.080
avg_monthly_contributors         11.182             7.545                     63.909
median_hours_to_first_review     12.303            16.131                     12.908
pct_reviewed_within_7d            0.565             0.553                      0.641
pct_merged_with_approval          0.762             0.919                      0.988
merge_rate                        0.874             0.796                      0.697
median_hours_to_merge            12.308            39.956                     35.599
pct_open_stale                    0.223             0.176                      0.331
open_backlog_trend_pct           11.781             3.480                      3.810
releases_per_year                15.592            10.277                      5.316
release_gap_cv                    0.943             0.686                      0.658
top5_author_share                 0.698             0.698                      0.402
2026-10-27 16:58:32.993 | INFO    | Flow run 'furry-taipan' - Direction-adjusted z-scores (+ = healthier)
repo                          dask/dask  plotly/plotly.py  scikit-learn/scikit-learn
median_hours_to_first_review       0.88             -1.40                       0.52
pct_reviewed_within_7d            -0.55             -0.85                       1.40
pct_merged_with_approval          -1.35              0.31                       1.04
merge_rate                         1.18              0.09                      -1.27
median_hours_to_merge              1.40             -0.88                      -0.52
pct_open_stale                     0.31              1.04                      -1.35
open_backlog_trend_pct            -1.41              0.75                       0.66
commit_trend_pct                  -1.41              0.68                       0.73
contributor_trend_pct             -0.76              1.41                      -0.66
top5_author_share                 -0.71             -0.71                       1.41
releases_per_year                  1.24             -0.03                      -1.21
release_gap_cv                    -1.41              0.59                       0.81
2026-10-27 16:58:32.996 | INFO    | Flow run 'furry-taipan' - HEALTH RANKING (score = weighted sum of dimension subscores)
 rank                      repo  score  Responsiveness  Throughput  Backlog  Activity trend  Contributor base  Release cadence
    1 scikit-learn/scikit-learn  0.164           0.989      -0.894   -0.344           0.732             0.379           -0.198
    2          plotly/plotly.py  0.077          -0.649      -0.394    0.894           0.682             0.353            0.283
    3                 dask/dask -0.240          -0.340       1.288   -0.550          -1.414            -0.732           -0.085
2026-10-27 16:58:33.014 | INFO    | Flow run 'furry-taipan' - Wrote tables health_scores and health_metric_scores to packages.duckdb
2026-10-27 16:58:33.033 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:35.906 | INFO    | Flow run 'furry-taipan' - Saved /tmp/prefect-flow-run-4e7slxaz/dp2-package-health-main/plots/1_dimension_profile.png
2026-10-27 16:58:35.909 | INFO    | Flow run 'furry-taipan' - Saved /tmp/prefect-flow-run-4e7slxaz/dp2-package-health-main/plots/2_monthly_trends.png
2026-10-27 16:58:35.910 | INFO    | Flow run 'furry-taipan' - Saved /tmp/prefect-flow-run-4e7slxaz/dp2-package-health-main/plots/3_review_speed_vs_merge_ratio.png
2026-10-27 16:58:35.913 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
2026-10-27 16:58:35.914 | INFO    | Flow run 'furry-taipan' - API odometer: 263 GitHub requests this flow run (GRAPHQL mode, full run, extract took 4.1 min)
2026-10-27 16:58:35.915 | INFO    | Flow run 'furry-taipan' - Final ranking (healthiest first): ['scikit-learn/scikit-learn', 'plotly/plotly.py', 'dask/dask']
2026-10-27 16:58:36.129 | INFO    | Flow run 'furry-taipan' - Finished in state Completed()
```

About 4.5 minutes end to end: the container started in seconds, GraphQL extraction took 4.1 minutes, and Tasks 2–6 took under 20 seconds. The plots were written inside the worker's temporary container, which is expected for a remote run. The ranking matches the README: scikit-learn, plotly.py, dask.

### Earlier run triggered from the CLI

The day before, the deployment's first run, `warm-yak` (flow run `58c41d90-dcfc-4576-87e6-2eabd3871521`), was triggered with `prefect deployment run 'cku5zp-package-health-flow/cku5zp-deployment'` while the web UI wasn't loading in my browser. It also completed in about 7 minutes (263 requests, PASS=49 in dbt).

### Next scheduled run

The deployment page shows the monthly schedule enabled ("At 12:00 AM on day 28 of the month") and the next auto-scheduled run, `fearless-dalmatian`, set for 2026-10-28 00:00 EDT.
