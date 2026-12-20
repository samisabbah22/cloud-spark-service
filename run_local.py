# runs the spark jobs on this computer with pyspark instead of aws glue
#
#   uv run python run_local.py --task profile --input_path data/samples/sales.csv
#   uv run python run_local.py --task prepare --input_path data/samples/sales.csv --prep_ops dropna,dedupe
#   uv run python run_local.py --task aggregation --input_path data/samples/sales.csv --executors 4
#
# input_path and output_path can be local paths or s3:// paths.
# s3 files are downloaded first and the results are uploaded at the end, so you only need
# s3 access (no glue). by default the results go to local_data/outputs/<run_id>/
import json
import os
import shutil
import sys
import time
import traceback
import uuid
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOCAL_DATA = ROOT / "local_data"

# spark has to start the python workers with the same python we are running
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
sys.path.insert(0, str(ROOT))

from spark_jobs.utils import parse_args  # noqa: E402


def to_spark_path(path):
    # spark on windows is happier with D:/folder/file than D:\folder\file
    return Path(path).resolve().as_posix()


def split_s3(path):
    bucket, _, key = path[5:].partition("/")
    return bucket, key


def download_s3(path):
    import boto3

    s3 = boto3.client("s3")
    bucket, key = split_s3(path)
    target = LOCAL_DATA / "s3_cache" / bucket / key.rstrip("/")
    if not key.endswith("/"):
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, key, str(target))
            return target
        except Exception:
            # maybe it is a folder like outputs/<id>/prepared
            key = key + "/"

    paginator = s3.get_paginator("list_objects_v2")
    found = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=key):
        for obj in page.get("Contents", []):
            rel = obj["Key"][len(key):]
            if rel == "" or rel.endswith("/"):
                continue
            dest = target / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, obj["Key"], str(dest))
            found += 1
    if found == 0:
        raise ValueError("nothing found at " + path)
    return target


def upload_s3(folder, path):
    import boto3

    s3 = boto3.client("s3")
    bucket, prefix = split_s3(path)
    prefix = prefix.strip("/")
    for f in Path(folder).rglob("*"):
        if f.is_file() and not f.name.endswith(".crc"):
            rel = f.relative_to(folder).as_posix()
            key = prefix + "/" + rel if prefix else rel
            s3.upload_file(str(f), bucket, key)
            print("uploaded", f"s3://{bucket}/{key}")


def check_windows():
    if os.name != "nt":
        return
    home = os.environ.get("HADOOP_HOME", "")
    if not home or not (Path(home) / "bin" / "winutils.exe").exists():
        print("WARNING: HADOOP_HOME\\bin\\winutils.exe not found. "
              "profile and aggregation usually work, but prepare (writes parquet) will fail. "
              "See docs/LOCAL_RUN.md")


def main():
    args = parse_args(sys.argv[1:])
    task = args.get("task")
    if not task or not args.get("input_path"):
        print(__doc__ or "usage: python run_local.py --task <task> --input_path <file> [--output_path <folder>]")
        raise SystemExit("missing --task or --input_path")

    executors = int(args.pop("executors", "2") or 2)
    run_id = args.get("run_id") or f"{datetime.now():%Y%m%d%H%M%S}-{task}-{executors}-{uuid.uuid4().hex[:6]}"
    args["run_id"] = run_id

    # where spark writes; if the user wants s3 we write here first and upload at the end
    s3_output = None
    output = args.get("output_path") or str(LOCAL_DATA / "outputs" / run_id)
    if output.startswith("s3://"):
        s3_output = output
        output = str(LOCAL_DATA / "outputs" / run_id)
    local_out = Path(output)
    if local_out.exists() and task == "prepare":
        shutil.rmtree(local_out / "prepared", ignore_errors=True)
    local_out.mkdir(parents=True, exist_ok=True)
    args["output_path"] = to_spark_path(local_out) + "/"

    status = {"run_id": run_id, "task": task, "status": "running", "executors": executors,
              "started_on": datetime.now().isoformat(timespec="seconds")}
    (local_out / "status.json").write_text(json.dumps(status, indent=2))
    start = time.time()

    spark = None
    try:
        check_windows()
        input_path = args["input_path"]
        if input_path.startswith("s3://"):
            print("downloading", input_path)
            input_path = download_s3(input_path)
        args["input_path"] = to_spark_path(input_path)

        from pyspark.sql import SparkSession

        # local[N] = N worker threads on this pc, like N executors on glue
        spark = (
            SparkSession.builder.appName("job-" + run_id)
            .master(f"local[{executors}]")
            .config("spark.sql.shuffle.partitions", str(max(executors * 2, 2)))
            .config("spark.driver.memory", os.environ.get("CSS_SPARK_MEMORY", "1g"))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        # spark_jobs.main reads sys.argv and uses the session we just made (getOrCreate)
        from spark_jobs import main as job_main
        argv = []
        for k, v in args.items():
            argv += ["--" + k, str(v)]
        sys.argv = ["run_local.py"] + argv
        job_main.main()

        if s3_output:
            upload_s3(local_out, s3_output)
        status["status"] = "completed"
    except BaseException as e:
        status["status"] = "failed"
        status["error_message"] = f"{type(e).__name__}: {e}"
        traceback.print_exc()
        raise SystemExit(1)
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass
        status["completed_on"] = datetime.now().isoformat(timespec="seconds")
        status["execution_time"] = round(time.time() - start, 2)
        (local_out / "status.json").write_text(json.dumps(status, indent=2))
        print(status["status"], "->", s3_output or local_out)


if __name__ == "__main__":
    main()
