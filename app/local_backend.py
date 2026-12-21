# same functions as aws_backend, but everything stays on this computer:
#   S3 bucket      -> local_data/ folder (raw/ and outputs/<run_id>/ like in the bucket)
#   Glue job run   -> python run_local.py in the background (pyspark local[N])
#   DynamoDB table -> local_data/jobs/<run_id>.json
import json
import os
import subprocess
import sys
import uuid
from datetime import datetime
from pathlib import Path

import config

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "local_data"
JOBS = DATA / "jobs"


def path_of(key):
    return DATA / key


def make_run_id(task, executors):
    now = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{now}-{task}-{executors}-{uuid.uuid4().hex[:6]}"


def file_exists(key):
    return path_of(key).exists()


def upload_file(filename, data):
    if len(data) > config.MAX_UPLOAD_MB * 1024 * 1024:
        raise Exception(f"file is bigger than {config.MAX_UPLOAD_MB} MB")

    filename = os.path.basename(filename.replace("\\", "/")).replace(" ", "_")
    name, ext = os.path.splitext(filename)
    if ext.lower() not in [".csv", ".json", ".parquet"]:
        raise Exception("only csv, json and parquet files are allowed")

    key = config.RAW_FOLDER + filename
    i = 1
    while file_exists(key):
        key = f"{config.RAW_FOLDER}{name}-{i}{ext}"
        i += 1

    path_of(key).parent.mkdir(parents=True, exist_ok=True)
    path_of(key).write_bytes(data)
    return key


def list_files():
    folder = path_of(config.RAW_FOLDER)
    folder.mkdir(parents=True, exist_ok=True)
    files = []
    for f in sorted(folder.iterdir()):
        if f.is_file():
            size = round(f.stat().st_size / 1024 / 1024, 2)
            files.append({"key": config.RAW_FOLDER + f.name, "label": f"{f.name} ({size} MB)"})
    return files


def list_prepared():
    result = []
    for job in get_jobs():
        if job["task"] == "prepare" and job["status"] == "completed":
            key = f"{config.OUTPUT_FOLDER}{job['run_id']}/prepared/"
            result.append({"key": key, "label": f"prepared from {job['dataset']} ({job['run_id']})"})
    return result


def get_columns(key):
    if not key.lower().endswith((".csv", ".json")):
        return []
    with open(path_of(key), "rb") as f:
        lines = f.read(65536).decode("utf-8", errors="ignore").splitlines()
    if not lines:
        return []
    first = lines[0].lstrip("\ufeff")
    if key.lower().endswith(".csv"):
        return [c.strip().strip('"') for c in first.split(",")]
    try:
        return list(json.loads(first).keys())
    except Exception:
        return []


def save_job(job):
    JOBS.mkdir(parents=True, exist_ok=True)
    (JOBS / f"{job['run_id']}.json").write_text(json.dumps(job, indent=2))


def start_job(run_id, dataset, task, executors, params=None, attempt=""):
    if executors not in config.EXECUTORS:
        raise Exception("executors must be 1, 2, 4 or 8")

    running = refresh_jobs()
    if running >= config.MAX_RUNNING_JOBS:
        raise Exception(f"there are already {running} jobs running, wait until one finishes")

    output_folder = path_of(f"{config.OUTPUT_FOLDER}{run_id}")
    output_folder.mkdir(parents=True, exist_ok=True)
    args = {
        "--input_path": path_of(dataset).as_posix(),
        "--output_path": output_folder.as_posix(),
        "--task": task,
        "--run_id": run_id,
        "--executors": str(executors),
    }
    if params:
        for k, v in params.items():
            if v is not None and v != "":
                args[k] = str(v)

    cmd = [sys.executable, str(ROOT / "run_local.py")]
    for k, v in args.items():
        cmd += [k, v]

    log = open(output_folder / "log.txt", "w")
    env = dict(os.environ, CSS_SPARK_MEMORY=config.SPARK_MEMORY)
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env=env)
    log.close()

    save_job({
        "run_id": run_id,
        "attempt": attempt,  # the pipeline run from the Home page this job belongs to
        "dataset": dataset,
        "task": task,
        "executors": executors,
        "status": "running",
        "glue_run_id": f"local-pid-{proc.pid}",
        "submitted_at": datetime.utcnow().isoformat(),
        "output_path": output_folder.as_posix() + "/",
        "arguments": json.dumps(args),
        "error_message": "",
    })
    return f"local-pid-{proc.pid}"


def update_job(job):
    # run_local.py writes status.json in the output folder when it starts and when it ends
    status_file = path_of(f"{config.OUTPUT_FOLDER}{job['run_id']}/status.json")
    if not status_file.exists():
        return job["status"]
    info = json.loads(status_file.read_text())
    job["status"] = info.get("status", job["status"])
    job["started_on"] = info.get("started_on", "")
    job["completed_on"] = info.get("completed_on", "")
    job["glue_execution_time"] = info.get("execution_time", 0)
    job["error_message"] = info.get("error_message", "")
    save_job(job)
    return job["status"]


def refresh_jobs():
    running = 0
    for job in get_jobs():
        if job["status"] in ["queued", "running"]:
            if update_job(job) in ["queued", "running"]:
                running += 1
    return running


def get_jobs():
    if not JOBS.exists():
        return []
    jobs = [json.loads(f.read_text()) for f in JOBS.glob("*.json")]
    jobs.sort(key=lambda j: j["submitted_at"], reverse=True)
    return jobs


def list_outputs(run_id):
    folder = path_of(f"{config.OUTPUT_FOLDER}{run_id}")
    keys = []
    if folder.exists():
        for f in sorted(folder.iterdir()):
            if f.is_file() and f.name != "status.json" and not f.name.startswith(("part-", "_", ".")):
                keys.append(f"{config.OUTPUT_FOLDER}{run_id}/{f.name}")
    return keys


def read_json(key):
    return json.loads(path_of(key).read_text())


def read_bytes(key):
    return path_of(key).read_bytes()


def download_link(key):
    # no web link for local files, use read_bytes with st.download_button instead
    return None
