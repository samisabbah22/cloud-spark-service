# same functions as aws_backend, but the spark jobs run on Databricks Free Edition:
#   Glue job run   -> one-time job run (python script task) on serverless compute
#   files and jobs -> CSS_STORAGE=s3: our S3 bucket (raw/, outputs/<run_id>/, jobs/<run_id>.json)
#                     CSS_STORAGE=volume: the Unity Catalog volume /Volumes/<catalog>/<schema>/<volume>
# in s3 mode the volume is only a copy for spark:
#   CSS_S3_DIRECT=yes: the job on Databricks copies the input S3 -> volume and the results volume -> S3
#                      itself (cloud to cloud, see databricks_entry.py)
#   otherwise:         this app copies them through this computer before and after the job
import io
import json
import os
import sys
import tempfile
import time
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
USE_S3 = config.STORAGE == "s3"

if USE_S3:
    import boto3
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        region_name=config.REGION,
        endpoint_url=f"https://s3.{config.REGION}.amazonaws.com",  # links must use the bucket's region
        aws_access_key_id=config.AWS_ACCESS_KEY_ID or None,
        aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY or None,
        # without timeouts a stuck download waits forever
        config=Config(signature_version="s3v4", connect_timeout=20, read_timeout=120,
                      retries={"max_attempts": 5, "mode": "standard"}),
    )


def path_of(key):
    return f"{VOLUME}/{key}"


class Entry:
    def __init__(self, name, is_directory, size=0):
        self.name = name
        self.is_directory = is_directory
        self.file_size = size


# ---------------- storage: the same small functions for S3 and for the volume ----------------

def store_list(folder):
    # files and folders directly inside one folder ([] if the folder is not there yet)
    folder = folder.rstrip("/") + "/"
    if not USE_S3:
        try:
            return list(w.files.list_directory_contents(path_of(folder).rstrip("/")))
        except NotFound:
            return []
    result = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.BUCKET, Prefix=folder, Delimiter="/"):
        for p in page.get("CommonPrefixes", []):
            result.append(Entry(p["Prefix"][len(folder):].rstrip("/"), True))
        for obj in page.get("Contents", []):
            name = obj["Key"][len(folder):]
            if name:
                result.append(Entry(name, False, obj["Size"]))
    return result


def store_exists(key):
    if not USE_S3:
        try:
            w.files.get_metadata(path_of(key))
            return True
        except NotFound:
            return False
    try:
        s3.head_object(Bucket=config.BUCKET, Key=key)
        return True
    except Exception:
        return False


def store_put(key, data, overwrite=True):
    if USE_S3:
        s3.put_object(Bucket=config.BUCKET, Key=key, Body=data)
    else:
        w.files.upload(path_of(key), io.BytesIO(data), overwrite=overwrite)


def store_get(key, first_bytes=None):
    if USE_S3:
        extra = {"Range": f"bytes=0-{first_bytes - 1}"} if first_bytes else {}
        return s3.get_object(Bucket=config.BUCKET, Key=key, **extra)["Body"].read()
    stream = w.files.download(path_of(key)).contents
    data = stream.read(first_bytes) if first_bytes else stream.read()
    stream.close()
    return data


def volume_size(key):
    try:
        return int(w.files.get_metadata(path_of(key)).content_length or -1)
    except NotFound:
        return -1


def say(text):
    print(text, flush=True)
    sys.stdout.flush()


def copy_to_volume(key):
    # S3 -> this computer -> volume (only when CSS_S3_DIRECT is off), a file or a folder (prepared/ parquet).
    # skipped if the same file is already in the volume (for example uploaded in the Databricks page)
    if key.endswith("/"):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config.BUCKET, Prefix=key):
            for obj in page.get("Contents", []):
                if not obj["Key"].endswith("/"):
                    copy_to_volume(obj["Key"])
        return
    size = s3.head_object(Bucket=config.BUCKET, Key=key)["ContentLength"]
    if volume_size(key) == size:
        return
    mb = size / 1024 / 1024
    start = time.time()
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=os.path.splitext(key)[1])
    tmp.close()
    try:
        done = {"bytes": 0, "next": 0}

        def progress(n):
            done["bytes"] += n
            pct = done["bytes"] * 100 // max(size, 1)
            if pct >= done["next"]:
                say(f"    downloading {key} from S3: {pct}% of {mb:.0f} MB ({time.time() - start:.0f}s)")
                done["next"] = pct + 10

        say(f"    copying {key} ({mb:.0f} MB) S3 -> this computer -> Databricks volume (one time only)")
        s3.download_file(config.BUCKET, key, tmp.name, Callback=progress)
        say(f"    uploading {key} to the Databricks volume...")
        t = time.time()
        w.files.upload_from(path_of(key), tmp.name, overwrite=True)
        say(f"    done in {time.time() - start:.0f}s (upload {time.time() - t:.0f}s)")
    except Exception as e:
        raise Exception(f"copying {key} to the Databricks volume failed after {time.time() - start:.0f}s: {e}")
    finally:
        os.remove(tmp.name)


def copy_to_s3(folder):
    # volume -> S3, the whole output folder of a job (json results and the prepared parquet)
    try:
        entries = list(w.files.list_directory_contents(path_of(folder).rstrip("/")))
    except NotFound:
        return
    for entry in entries:
        key = folder.rstrip("/") + "/" + entry.name
        if entry.is_directory:
            copy_to_s3(key + "/")
        else:
            # the Databricks download is a stream boto3 can't take, so read it into bytes first
            stream = w.files.download(path_of(key)).contents
            data = stream.read()
            stream.close()
            s3.put_object(Bucket=config.BUCKET, Key=key, Body=data)


def make_run_id(task, executors):
    now = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{now}-{task}-{executors}-{uuid.uuid4().hex[:6]}"


def file_exists(key):
    return store_exists(key)


def list_folder(key):
    return store_list(key)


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

    store_put(key, data, overwrite=False)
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
    head = store_get(key, first_bytes=65536)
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
    store_put(f"{JOBS_FOLDER}{job['run_id']}.json", data)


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
    if USE_S3 and config.S3_DIRECT:
        # the job copies the files itself; only names here, the AWS keys are in the Databricks secret scope
        arg_list += ["--s3_bucket", config.BUCKET, "--s3_region", config.REGION, "--s3_scope", config.DBX_SECRET_SCOPE,
                     "--s3_input", dataset, "--s3_output", f"{config.OUTPUT_FOLDER}{run_id}/"]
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
        "s3_direct": USE_S3 and config.S3_DIRECT,  # the job itself writes the results to S3
        "error_message": "",
    }
    save_job(job)

    try:
        if USE_S3 and not config.S3_DIRECT:
            copy_to_volume(dataset)  # spark on databricks can only read the volume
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
                spec=compute.Environment(environment_version=config.DBX_ENV_VERSION,
                                         dependencies=["boto3"] if USE_S3 and config.S3_DIRECT else None),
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
    if status == "completed" and USE_S3 and not job.get("copied_to_s3"):
        if not job.get("s3_direct"):
            copy_to_s3(f"{config.OUTPUT_FOLDER}{job['run_id']}/")  # the job didn't copy them itself
        job["copied_to_s3"] = True
        job["output_path"] = f"s3://{config.BUCKET}/{config.OUTPUT_FOLDER}{job['run_id']}/"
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
            result.append(json.loads(store_get(JOBS_FOLDER + entry.name)))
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
    return store_get(key)


def download_link(key):
    # S3: a link that works for 15 minutes. volumes have no public links, the page streams the file instead
    if USE_S3:
        return s3.generate_presigned_url("get_object", Params={"Bucket": config.BUCKET, "Key": key}, ExpiresIn=900)
    return None
