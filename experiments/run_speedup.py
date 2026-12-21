# runs the speedup test by itself and adds every run to experiments/raw_runs.csv
# it runs ONE job at a time (two jobs at once would share the cluster and ruin the timing)
#
# example (Databricks):
#   . $HOME\cloud-spark-dbx-env.ps1
#   uv run python experiments/run_speedup.py --dataset raw/big.csv --task kmeans --repeats 3
#   uv run python experiments/run_speedup.py --dataset raw/big.csv --task aggregation --repeats 3 --time_col InvoiceDate --value_col Quantity
# any other --name value is passed to the spark task, like in the Home page
#
# example (local pyspark on this pc, local[N] = N real cpu cores; new PowerShell window, no env file):
#   $env:CSS_MODE = "local"; $env:CSS_SPARK_MEMORY = "4g"
#   uv run python infra/upload_data.py D:\data\big.csv
#   uv run python experiments/run_speedup.py --dataset raw/big.csv --task kmeans --repeats 3
# every row of raw_runs.csv says where it ran (platform = databricks or local)
# then: uv run python experiments/analysis.py   (or open the Speedup page in the app)
import csv
import os
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
os.chdir(ROOT)

import backend  # noqa: E402
import config  # noqa: E402

RESULT_FILE = {"profile": "profile.json", "prepare": "prepare_summary.json"}
HEADER = ["platform", "dataset", "task", "executors", "glue_workers", "repeat", "script_seconds", "glue_execution_time", "run_id"]


def check_header(out):
    # older files have fewer columns: rewrite them with all the columns (the old runs were on databricks)
    if not out.exists() or out.stat().st_size == 0:
        return
    with open(out, newline="") as f:
        rows = list(csv.DictReader(f))
    with open(out, newline="") as f:
        if next(csv.reader(f), []) == HEADER:
            return
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=HEADER)
        w.writeheader()
        for row in rows:
            row.setdefault("platform", "databricks")
            w.writerow({k: row.get(k) or "" for k in HEADER})


def parse(argv):
    args = {}
    i = 0
    while i < len(argv):
        name = argv[i]
        value = argv[i + 1] if i + 1 < len(argv) else ""
        args[name] = value
        i += 2
    return args


def wait_for(run_id):
    while True:
        time.sleep(15)
        backend.refresh_jobs()
        job = [j for j in backend.get_jobs() if j["run_id"] == run_id][0]
        print("   ", job["status"])
        if job["status"] in ["completed", "failed"]:
            return job


def main():
    args = parse(sys.argv[1:])
    dataset = args.pop("--dataset", "")
    task = args.pop("--task", "")
    repeats = int(args.pop("--repeats", "3"))
    executors_list = [int(x) for x in args.pop("--executors", "1,2,4,8").split(",")]
    save_csv = args.pop("--no_csv", "") == ""  # --no_csv yes = only a test run, nothing saved
    if not dataset or not task:
        print("usage: python experiments/run_speedup.py --dataset raw/<file> --task <task> [--repeats 3] [--executors 1,2,4,8] [--no_csv yes] [--other_param value]")
        return

    out = ROOT / "experiments" / "raw_runs.csv"
    check_header(out)
    new_file = not out.exists() or out.stat().st_size == 0
    print(f"mode {config.MODE}, dataset {dataset}, task {task}, {repeats} repeats, executors {executors_list}")

    failed = 0
    # every run of this script is one group in the app (Results and Speedup pages)
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    # repeat on the outside so a slow minute on the cloud does not hit only one executor count
    for repeat in range(1, repeats + 1):
        for executors in executors_list:
            run_id = backend.make_run_id(task, executors)
            print(f"repeat {repeat}, {executors} executors: {run_id}")
            attempt = f"speedup-{task}-{stamp}-r{repeat}"
            backend.start_job(run_id, dataset, task, executors, args, attempt)
            # databricks needs a minute to get the machines; that time is not counted in glue_execution_time
            job = wait_for(run_id)
            if job["status"] != "completed":
                print("    FAILED:", job.get("error_message", ""))
                failed += 1
                continue

            name = RESULT_FILE.get(task, "metrics.json")
            seconds = backend.read_json(f"{config.OUTPUT_FOLDER}{run_id}/{name}").get("seconds", "")
            print(f"    done: spark {seconds}s, whole job {job.get('glue_execution_time')}s")
            if not save_csv:
                continue
            with open(out, "a", newline="") as f:
                w = csv.writer(f)
                if new_file:
                    w.writerow(HEADER)
                    new_file = False
                # glue_workers: on databricks serverless we can't choose machines, so = the parallelism.
                # locally it is local[N] = N cpu cores of this pc
                workers = executors
                w.writerow([config.MODE, dataset, task, executors, workers, repeat, seconds, job.get("glue_execution_time", ""), run_id])

    if failed:
        print(f"{failed} runs failed, see the errors above")
        sys.exit(1)
    if save_csv:
        print("saved to experiments/raw_runs.csv, now run: uv run python experiments/analysis.py")


if __name__ == "__main__":
    main()
