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

## Log of one manually triggered run

**Run:** `warm-yak` (flow run `58c41d90-dcfc-4576-87e6-2eabd3871521`) · triggered 2026-10-26 13:13 EDT · **Completed**

The run was triggered manually on demand, with the CLI equivalent of the UI's **Run** button:

```bash
prefect deployment run 'cku5zp-package-health-flow/cku5zp-deployment'
```

The SDS Prefect web UI rendered as a blank page in my browser at the time; the API and worker were working normally. The log below was retrieved with `prefect flow-run logs 58c41d90-dcfc-4576-87e6-2eabd3871521`. The per-test RUN/PASS lines of the dbt console output are shortened to its summary; the per-node results logged by the flow are kept in full.

```
2026-10-26 17:13:16.711 | INFO    | Flow run 'warm-yak' - Worker 'KubernetesWorker 9b5579bd-3a84-4b0b-a05a-28e2a22d6e11' submitting flow run '58c41d90-dcfc-4576-87e6-2eabd3871521'
2026-10-26 17:13:17.097 | INFO    | Flow run 'warm-yak' - Creating Kubernetes job...
2026-10-26 17:13:17.123 | INFO    | Flow run 'warm-yak' - Kubernetes job 'warm-yak-tllgj' created in namespace 'uvasds-services'
2026-10-26 17:13:17.136 | INFO    | Flow run 'warm-yak' - Flow run 'warm-yak' submitted to infrastructure
2026-10-26 17:16:11.985 | INFO    | Flow run 'warm-yak' - Running 1 deployment pull step(s)
2026-10-26 17:16:11.992 | INFO    | Flow run 'warm-yak' - Executing deployment step: git_clone
2026-10-26 17:16:13.431 | INFO    | Flow run 'warm-yak' - Deployment step 'git_clone' completed successfully
2026-10-26 17:16:13.487 | INFO    | Flow run 'warm-yak' - All deployment steps completed successfully
2026-10-26 17:16:16.813 | INFO    | Flow run 'warm-yak' - Beginning flow run 'warm-yak' for flow 'cku5zp-package-health-flow'
2026-10-26 17:16:16.861 | INFO    | Flow run 'warm-yak' - Start mode -> first run: data/raw/ is empty
2026-10-26 17:16:16.862 | INFO    | Flow run 'warm-yak' - Ingestion mode -> GRAPHQL for pull requests and reviews
2026-10-26 17:16:16.863 | INFO    | Flow run 'warm-yak' - Request window -> FULL: since 2024-01-01
2026-10-26 17:16:51.422 | INFO    | Flow run 'warm-yak' - plotly/plotly.py           commits       records=  2813  pages fetched=   29  skipped (on disk)=    0
2026-10-26 17:16:51.424 | INFO    | Flow run 'warm-yak' - plotly/plotly.py           releases      records=   109  pages fetched=    2  skipped (on disk)=    0
2026-10-26 17:16:51.424 | INFO    | Flow run 'warm-yak' - plotly/plotly.py           graphql_pulls records=   800  pages fetched=   16  skipped (on disk)=    0
2026-10-26 17:16:51.425 | INFO    | Flow run 'warm-yak' - plotly/plotly.py           pr_reviews    records=   109  pages fetched=    2  skipped (on disk)=    0
2026-10-26 17:16:51.428 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:17:01.355 | INFO    | Flow run 'warm-yak' - dask/dask                  commits       records=  1371  pages fetched=   14  skipped (on disk)=    0
2026-10-26 17:17:01.356 | INFO    | Flow run 'warm-yak' - dask/dask                  releases      records=    44  pages fetched=    1  skipped (on disk)=    0
2026-10-26 17:17:01.357 | INFO    | Flow run 'warm-yak' - dask/dask                  graphql_pulls records=  1400  pages fetched=   28  skipped (on disk)=    0
2026-10-26 17:17:01.358 | INFO    | Flow run 'warm-yak' - dask/dask                  pr_reviews    records=     0  pages fetched=    0  skipped (on disk)=    0
2026-10-26 17:17:01.361 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:16.098 | INFO    | Flow run 'warm-yak' - scikit-learn/scikit-learn  commits       records=  3333  pages fetched=   34  skipped (on disk)=    0
2026-10-26 17:20:16.099 | INFO    | Flow run 'warm-yak' - scikit-learn/scikit-learn  releases      records=    51  pages fetched=    1  skipped (on disk)=    0
2026-10-26 17:20:16.100 | INFO    | Flow run 'warm-yak' - scikit-learn/scikit-learn  graphql_pulls records=  6300  pages fetched=  126  skipped (on disk)=    0
2026-10-26 17:20:16.101 | INFO    | Flow run 'warm-yak' - scikit-learn/scikit-learn  pr_reviews    records=   605  pages fetched=   10  skipped (on disk)=    0
2026-10-26 17:20:16.104 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:16.109 | INFO    | Flow run 'warm-yak' - API odometer: requests this run by repo and endpoint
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
2026-10-26 17:20:16.110 | INFO    | Flow run 'warm-yak' - Extract finished (GRAPHQL mode, full run): 263 requests in 4.0 min (0.0 min sleeping for rate-limit resets); GraphQL points used: 170
2026-10-26 17:20:16.113 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:17.889 | INFO    | Flow run 'warm-yak' - raw_commits        files=   77  records in files=  7517  rows before=     0  after load #1=  7517  after load #2 (same files)=  7517
2026-10-26 17:20:19.567 | INFO    | Flow run 'warm-yak' - raw_pull_requests  files=  170  records in files=  8500  rows before=     0  after load #1=  8500  after load #2 (same files)=  8500
2026-10-26 17:20:20.488 | INFO    | Flow run 'warm-yak' - raw_pr_reviews     files=  182  records in files= 21742  rows before=     0  after load #1= 21742  after load #2 (same files)= 21742
2026-10-26 17:20:20.529 | INFO    | Flow run 'warm-yak' - raw_releases       files=    4  records in files=   204  rows before=     0  after load #1=   204  after load #2 (same files)=   204
2026-10-26 17:20:20.553 | INFO    | Flow run 'warm-yak' - _load_state after this load:
                     repo   endpoint            max_updated_at  rows_in_table
                dask/dask    commits 2026-09-29 10:11:02+00:00           1371
                dask/dask pr_reviews 2026-09-29 10:10:55+00:00           1985
                dask/dask      pulls 2026-10-26 17:01:19+00:00           1400
                dask/dask   releases 2026-08-24 19:22:50+00:00             44
         plotly/plotly.py    commits 2026-10-23 15:42:25+00:00           2813
         plotly/plotly.py pr_reviews 2026-10-23 15:42:09+00:00           1581
         plotly/plotly.py      pulls 2026-10-24 16:05:49+00:00            800
         plotly/plotly.py   releases 2026-09-15 19:15:12+00:00            109
scikit-learn/scikit-learn    commits 2026-10-26 14:13:29+00:00           3333
scikit-learn/scikit-learn pr_reviews 2026-10-26 14:50:24+00:00          18176
scikit-learn/scikit-learn      pulls 2026-10-26 17:13:08+00:00           6300
scikit-learn/scikit-learn   releases 2026-09-11 09:38:12+00:00             51
2026-10-26 17:20:20.943 | INFO    | Flow run 'warm-yak' - Wrote marker data/raw/_LOADED
2026-10-26 17:20:20.947 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:30.988 | INFO    | Flow run 'warm-yak' - dbt build output:
17:20:23  Running with dbt=1.12.6
17:20:23  Registered adapter: duckdb=1.11.0
17:20:27  Found 8 models, 41 data tests, 4 sources, 500 macros
          ... (49 RUN/OK/PASS lines, one per model and test) ...
17:20:30  Finished running 4 table models, 41 data tests, 4 view models in 0 hours 0 minutes and 2.56 seconds (2.56s).
17:20:30  Completed successfully
17:20:30  Done. PASS=49 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=49
2026-10-26 17:20:30.995 | INFO    | Flow run 'warm-yak' - model  SUCCESS stg_releases
2026-10-26 17:20:30.996 | INFO    | Flow run 'warm-yak' - model  SUCCESS stg_pr_reviews
2026-10-26 17:20:30.996 | INFO    | Flow run 'warm-yak' - model  SUCCESS stg_pull_requests
2026-10-26 17:20:30.997 | INFO    | Flow run 'warm-yak' - model  SUCCESS stg_commits
2026-10-26 17:20:31.009 | INFO    | Flow run 'warm-yak' - test   PASS    assert_pr_closed_after_created
2026-10-26 17:20:31.010 | INFO    | Flow run 'warm-yak' - test   PASS    assert_review_after_pr_created
2026-10-26 17:20:31.015 | INFO    | Flow run 'warm-yak' - test   PASS    relationships_stg_pr_reviews_pr_key__pr_key__ref_stg_pull_requests_
2026-10-26 17:20:31.019 | INFO    | Flow run 'warm-yak' - model  SUCCESS fct_releases
2026-10-26 17:20:31.021 | INFO    | Flow run 'warm-yak' - model  SUCCESS fct_pull_requests
2026-10-26 17:20:31.029 | INFO    | Flow run 'warm-yak' - model  SUCCESS mart_repo_monthly
2026-10-26 17:20:31.031 | INFO    | Flow run 'warm-yak' - model  SUCCESS mart_health_inputs
          ... (remaining generic tests: all PASS) ...
2026-10-26 17:20:31.034 | INFO    | Flow run 'warm-yak' - dbt build: 49 nodes, 0 failed (dbt's own log: logs/dbt/dbt.log)
2026-10-26 17:20:31.036 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:32.560 | INFO    | Flow run 'warm-yak' - Completeness: landed files -> raw tables -> staging models
  endpoint                      repo  in_files  raw_rows  stg_rows  dropped_by_rule status
   commits                 dask/dask      1371      1371      1371                0     OK
   commits          plotly/plotly.py      2813      2813      2813                0     OK
   commits scikit-learn/scikit-learn      3333      3333      3333                0     OK
     pulls                 dask/dask      1400      1400      1400                0     OK
     pulls          plotly/plotly.py       800       800       800                0     OK
     pulls scikit-learn/scikit-learn      6300      6300      6300                0     OK
pr_reviews                 dask/dask      1985      1985      1985                0     OK
pr_reviews          plotly/plotly.py      1581      1581      1581                0     OK
pr_reviews scikit-learn/scikit-learn     18176     18176     18176                0     OK
  releases                 dask/dask        44        44        44                0     OK
  releases          plotly/plotly.py       109       109       109                0     OK
  releases scikit-learn/scikit-learn        51        51        51                0     OK
2026-10-26 17:20:32.565 | INFO    | Flow run 'warm-yak' - Every repo has commits in all 33 complete months of the window
2026-10-26 17:20:32.832 | INFO    | Flow run 'warm-yak' - Outlier rule: value > Q3 + 3 x IQR, computed separately for each repo
2026-10-26 17:20:32.842 | INFO    | Flow run 'warm-yak' - Time to merge: flagged PRs per repo
                           flagged  cutoff_days
dask/dask                       73         11.9
plotly/plotly.py                57         39.4
scikit-learn/scikit-learn      368         31.7
2026-10-26 17:20:32.849 | INFO    | Flow run 'warm-yak' - Decision: KEEP all flagged records. ...
2026-10-26 17:20:32.856 | INFO    | Flow run 'warm-yak' - Descriptive statistics (hours unless noted)
                     repo  review_median_h  review_p90_h  merge_median_h  merge_p90_h  prs_in_window  commits_per_week  releases_per_year
                dask/dask             12.3         211.5            12.3        216.8           1216               9.3               15.6
         plotly/plotly.py             16.1         701.3            40.0       1130.4            670              19.1               10.3
scikit-learn/scikit-learn             12.9         272.7            35.5        839.8           5171              22.7                5.3
2026-10-26 17:20:32.869 | INFO    | Flow run 'warm-yak' - All completeness checks passed
2026-10-26 17:20:32.872 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:32.923 | INFO    | Flow run 'warm-yak' - HEALTH RANKING (score = weighted sum of dimension subscores)
 rank                      repo  score  Responsiveness  Throughput  Backlog  Activity trend  Contributor base  Release cadence
    1          plotly/plotly.py  0.100          -0.650      -0.392    1.052           0.682             0.353            0.283
    2 scikit-learn/scikit-learn  0.013           0.988      -0.894   -1.345           0.732             0.379           -0.198
    3                 dask/dask -0.114          -0.338       1.286    0.293          -1.414            -0.732           -0.085
2026-10-26 17:20:32.940 | INFO    | Flow run 'warm-yak' - Wrote tables health_scores and health_metric_scores to packages.duckdb
2026-10-26 17:20:32.953 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:35.302 | INFO    | Flow run 'warm-yak' - Saved /tmp/prefect-flow-run-xvh66x2o/dp2-package-health-main/plots/1_dimension_profile.png
2026-10-26 17:20:35.304 | INFO    | Flow run 'warm-yak' - Saved /tmp/prefect-flow-run-xvh66x2o/dp2-package-health-main/plots/2_monthly_trends.png
2026-10-26 17:20:35.305 | INFO    | Flow run 'warm-yak' - Saved /tmp/prefect-flow-run-xvh66x2o/dp2-package-health-main/plots/3_review_speed_vs_merge_ratio.png
2026-10-26 17:20:35.308 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
2026-10-26 17:20:35.309 | INFO    | Flow run 'warm-yak' - API odometer: 263 GitHub requests this flow run (GRAPHQL mode, full run, extract took 4.0 min)
2026-10-26 17:20:35.309 | INFO    | Flow run 'warm-yak' - Final ranking (healthiest first): ['plotly/plotly.py', 'scikit-learn/scikit-learn', 'dask/dask']
2026-10-26 17:20:35.917 | INFO    | Flow run 'warm-yak' - Finished in state Completed()
```

About 7 minutes end to end: about 3 minutes for Kubernetes to start the container and install packages, 4 minutes of GraphQL extraction, and under 20 seconds for Tasks 2–6. The plots were written inside the worker's temporary container, which is expected for a remote run.
