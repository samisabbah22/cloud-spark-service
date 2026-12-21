# Run the Spark jobs on Databricks (Free Edition)

AWS Glue is blocked, so the Spark jobs run on Databricks Free Edition. The same `spark_jobs/` code
runs there; the Glue and local paths still work (`CSS_MODE` = `aws`, `databricks` or `local`).

| | Glue (`CSS_MODE=aws`) | Databricks (`CSS_MODE=databricks`) | Local (`CSS_MODE=local`) |
|---|---|---|---|
| Spark runs on | Glue workers (G.1X) | Databricks serverless compute (Spark Connect) | your PC |
| "Executors" 1/2/4/8 | Glue workers + 1 driver | `--parallelism N`: the data is split into N parts and `spark.sql.shuffle.partitions = N` | CPU threads |
| Files | S3 `raw/`, `outputs/` | S3 bucket `raw/`, `outputs/` (`CSS_STORAGE=s3`), copied to the volume `/Volumes/workspace/default/cloud_spark/` for Spark | `local_data/` |
| Job list | DynamoDB | S3 `jobs/<run_id>.json` (or the volume with `CSS_STORAGE=volume`) | `local_data/jobs/` |
| Job submit | Glue `start_job_run` | Jobs API one-time run (`runs/submit`), python script task, serverless environment 4 | `run_local.py` |
| Code | `spark_jobs.zip` in S3 | `/Workspace/Shared/cloud-spark/` (`databricks_entry.py` + `spark_jobs/`) | the repo |
| Cost | per DPU-hour | free (daily fair-use limit) | free |

## Files in our S3 bucket (`CSS_STORAGE=s3`)

Free Edition can't read S3 by itself (no external locations, and serverless blocks outside storage),
so the app keeps everything in the S3 bucket `cloud-spark-iugaza-2026` (`raw/`, `outputs/<run_id>/`,
`jobs/<run_id>.json`) and uses the volume only as a copy for Spark:

1. upload: the app writes the file to `s3://<bucket>/raw/`
2. before a job: the app copies the input from S3 to the volume (skipped if the same file is already there)
3. Spark on Databricks reads the volume copy and writes `outputs/<run_id>/` in the volume
4. when the job is completed: the app copies the whole output folder back to `s3://<bucket>/outputs/<run_id>/`
5. results, downloads (15-minute S3 links) and the job list are read from S3

The app uses the IAM user `cloud-spark-app`, which can only read and write this bucket
(`infra/aws_s3_app_user.ps1` makes it and adds its key to the settings files).
With `CSS_STORAGE=volume` (the default) everything stays in the volume like before.

## The speedup test on serverless

Free Edition only has serverless compute: Databricks picks the machines, we can't set 1, 2, 4 or 8
workers. The closest setting we control is the **degree of parallelism**: with `--parallelism N`
every task works on N data partitions, so at most N Spark tasks run at the same time. That is the
"equivalent worker configuration" for the report (the brief allows the closest setup when it is
documented). Same dataset and same task parameters for every run.

`glue_execution_time` = the task's `execution_duration` from the Jobs API: the time the code ran,
without the time Databricks needs to get the machines.

## Differences on serverless (already handled in the code)

- `df.cache()` is not allowed: `cache_if_possible()` in `utils.py` skips it there.
- `df.rdd` does not exist (Spark Connect): `partition_count()` in `utils.py` is used instead.
- The FPGrowth model is not supported: `fpgrowth.py` then finds the same kind of rules
  (item A -> item B, support, confidence, lift) with Spark joins and counts. `metrics.json` says
  which `method` was used. Write this in the report: *the task was not available on the platform,
  so we used a suitable alternative*.
- ANSI mode is on by default there; `main.py` turns it off so bad dates become null like on Spark 3.5.

## Setup and use

```powershell
uv run python infra/databricks_setup.py           # A, once: volume, code upload, settings files
uv run python infra/databricks_setup.py --test    # runs one Profile job
uv run python infra/databricks_setup.py --code    # after every change in spark_jobs/
. $HOME\cloud-spark-dbx-env.ps1                   # then the app or the scripts use Databricks
uv run streamlit run app/Home.py
uv run python infra/upload_data.py D:\data\big.csv
uv run python experiments/run_speedup.py --dataset raw/big.csv --task kmeans --repeats 3
uv run python experiments/analysis.py --time-col glue_execution_time
```

## Common errors

| Error | Fix |
|---|---|
| `CSS_DBX_HOST and CSS_DBX_TOKEN are not set` | Run `. $HOME\cloud-spark-dbx-env.ps1` in this PowerShell window. |
| `Invalid access token` / 401 | The token expired or was deleted. Make a new one and run `databricks_setup.py` again. |
| `No module named 'spark_jobs.clustering'` (or supervised) | The new file is not uploaded yet: A runs `databricks_setup.py --code`. |
| Job fails with a quota / usage limit message | Free Edition daily limit. Wait until tomorrow, the data is kept. |
| Job stays `queued` | Free Edition runs at most 5 tasks at once; wait for the others. |
