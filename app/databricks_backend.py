# same functions as aws_backend, but on Databricks Free Edition:
#   S3 bucket      -> Unity Catalog volume /Volumes/<catalog>/<schema>/<volume>: raw/, outputs/<run_id>/
#   Glue job run   -> one-time job run (python script task) on serverless compute
#   DynamoDB table -> one small json per job in the volume: jobs/<run_id>.json
import io
import json
import os
import uuid
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service import compute, jobs

import config

if not config.DBX_HOST or not config.DBX_TOKEN:
    raise Exception("CSS_DBX_HOST and CSS_DBX_TOKEN are not set, see docs/DATABRICKS_RUN.md")

w = WorkspaceClient(host=config.DBX_HOST, token=config.DBX_TOKEN)

VOLUME = f"/Volumes/{config.DBX_CATALOG}/{config.DBX_SCHEMA}/{config.DBX_VOLUME}"
JOBS_FOLDER = "jobs/"


def path_of(key):
    return f"{VOLUME}/{key}"


def make_run_id(task, executors):
    now = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{now}-{task}-{executors}-{uuid.uuid4().hex[:6]}"


def file_exists(key):
    try:
        w.files.get_metadata(path_of(key))
        return True
    except NotFound:
        return False


def list_folder(key):
    # files and folders directly inside one folder of the volume ([] if the folder is not there yet)
    try:
        return list(w.files.list_directory_contents(path_of(key).rstrip("/")))
    except NotFound:
        return []


def upload_file(filename, data):
    if len(data) > config.MAX_UPLOAD_MB * 1024 * 1024:
        raise Exception(f"file is bigger than {config.MAX_UPLOAD_MB} MB")

    filename = os.path.basename(filename.replace("\\", "/")).replace(" ", "_")
    name, ext = os.path.splitext(filename)
    if ext.lower() not in [".csv", ".json", ".parquet"]:
        raise Exception("only csv, json and parquet files are allowed")

    # if the name is taken add a number so we dont overwrite
    key = config.RAW_FOLDER + filename
    i = 1
    while file_exists(key):
        key = f"{config.RAW_FOLDER}{name}-{i}{ext}"
        i += 1

    w.files.upload(path_of(key), io.BytesIO(data), overwrite=False)
    return key


def list_files():
    files = []
    for entry in list_folder(config.RAW_FOLDER):
        if entry.is_directory:
            continue
        size = round((entry.file_size or 0) / 1024 / 1024, 2)
        files.append({"key": config.RAW_FOLDER + entry.name, "label": f"{entry.name} ({size} MB)"})
    return sorted(files, key=lambda f: f["key"])


def list_prepared():
    # every prepare job that finished has a prepared/ folder with parquet files
    result = []
    for job in get_jobs():
        if job["task"] == "prepare" and job["status"] == "completed":
            key = f"{config.OUTPUT_FOLDER}{job['run_id']}/prepared/"
            result.append({"key": key, "label": f"prepared from {job['dataset']} ({job['run_id']})"})
    return result


def get_columns(key):
    # read the first 64 KB only to get the column names (parquet -> empty list)
    if not key.lower().endswith((".csv", ".json")):
        return []
    stream = w.files.download(path_of(key)).contents
    head = stream.read(65536)
    stream.close()
    lines = head.decode("utf-8", errors="ignore").splitlines()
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
    data = json.dumps(job, indent=2).encode("utf-8")
    w.files.upload(path_of(f"{JOBS_FOLDER}{job['run_id']}.json"), io.BytesIO(data), overwrite=True)


def to_status(state):
    if state is None or state.life_cycle_state is None:
        return "queued"
    life = state.life_cycle_state
    L = jobs.RunLifeCycleState
    if life in [L.QUEUED, L.PENDING, L.BLOCKED, L.WAITING_FOR_RETRY]:
        return "queued"
    if life in [L.RUNNING, L.TERMINATING]:
        return "running"
    if life == L.TERMINATED and state.result_state == jobs.RunResultState.SUCCESS:
        return "completed"
    return "failed"  # failed, canceled, timed out, skipped, internal error


def start_job(run_id, dataset, task, executors, params=None, attempt=""):
    if executors not in config.EXECUTORS:
        raise Exception("executors must be 1, 2, 4 or 8")

    running = refresh_jobs()
    if running >= config.MAX_RUNNING_JOBS:
        raise Exception(f"there are already {running} jobs running, wait until one finishes")

    output_path = path_of(f"{config.OUTPUT_FOLDER}{run_id}/")
    args = {
        "--input_path": path_of(dataset),
        "--output_path": output_path,
        "--task": task,
        "--run_id": run_id,
        # serverless: we can't pick the workers, so "executors" = how many parts the data is split into
        "--parallelism": str(executors),
    }
    if params:
        for k, v in params.items():
            if v is not None and v != "":
                args[k] = str(v)
    arg_list = ["--code_dir", config.DBX_CODE_DIR]
    for k, v in args.items():
        arg_list += [k, v]

    job = {
        "run_id": run_id,
        "attempt": attempt,  # the pipeline run from the Home page this job belongs to
        "dataset": dataset,
        "task": task,
        "executors": executors,
        "status": "submitting",
        "glue_run_id": "",
        "submitted_at": datetime.utcnow().isoformat(),
        "output_path": output_path,
        "arguments": json.dumps(args),
        "error_message": "",
    }
    save_job(job)

    try:
        waiter = w.jobs.submit(
            run_name="job-" + run_id,
            tasks=[jobs.SubmitTask(
                task_key="spark",
                spark_python_task=jobs.SparkPythonTask(
                    python_file=f"{config.DBX_CODE_DIR}/databricks_entry.py",
                    parameters=arg_list,
                    source=jobs.Source.WORKSPACE,
                ),
                environment_key="default",
            )],
            environments=[jobs.JobEnvironment(
                environment_key="default",
                spec=compute.Environment(environment_version=config.DBX_ENV_VERSION),
            )],
        )
        db_run_id = str(waiter.response.run_id)
    except Exception as e:
        job["status"] = "failed"
        job["error_message"] = str(e)
        save_job(job)
        raise

    job["status"] = "queued"
    job["glue_run_id"] = db_run_id
    save_job(job)
    return db_run_id


def ms_to_text(ms):
    if not ms:
        return ""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def update_job(job):
    run = w.jobs.get_run(int(job["glue_run_id"]))
    task = run.tasks[0] if run.tasks else run
    status = to_status(task.state or run.state)

    job["status"] = status
    job["started_on"] = ms_to_text(task.start_time)
    job["completed_on"] = ms_to_text(task.end_time) if status in ["completed", "failed"] else ""
    # execution_duration = the time the code ran, without the minutes databricks needs to get the machines
    job["glue_execution_time"] = round((task.execution_duration or 0) / 1000, 1)
    job["run_page_url"] = run.run_page_url or ""
    job["error_message"] = ""
    if status == "failed":
        message = (task.state.state_message if task.state else "") or ""
        try:
            out = w.jobs.get_run_output(task.run_id)
            if out.error:
                message = out.error
        except Exception:
            pass
        job["error_message"] = message
    save_job(job)
    return status


def refresh_jobs():
    running = 0
    for job in get_jobs():
        if job["status"] in ["queued", "running"] and job.get("glue_run_id"):
            if update_job(job) in ["queued", "running"]:
                running += 1
    return running


def get_jobs():
    result = []
    for entry in list_folder(JOBS_FOLDER):
        if entry.name.endswith(".json"):
            result.append(json.loads(w.files.download(entry.path).contents.read()))
    result.sort(key=lambda j: j["submitted_at"], reverse=True)
    return result


def list_outputs(run_id):
    keys = []
    for entry in list_folder(f"{config.OUTPUT_FOLDER}{run_id}/"):
        # skip the prepared parquet folder and spark's own files
        if entry.is_directory or entry.name.startswith(("part-", "_", ".")):
            continue
        keys.append(f"{config.OUTPUT_FOLDER}{run_id}/{entry.name}")
    return keys


def read_json(key):
    return json.loads(read_bytes(key))


def read_bytes(key):
    return w.files.download(path_of(key)).contents.read()


def download_link(key):
    # volumes have no public links, the Results page streams the file instead
    return None
