import json
import os
import uuid
from datetime import datetime

import boto3

import config

s3 = boto3.client("s3", region_name=config.REGION)
glue = boto3.client("glue", region_name=config.REGION)
table = boto3.resource("dynamodb", region_name=config.REGION).Table(config.TABLE_NAME)


def make_run_id(task, executors):
    now = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{now}-{task}-{executors}-{uuid.uuid4().hex[:6]}"


def file_exists(key):
    try:
        s3.head_object(Bucket=config.BUCKET, Key=key)
        return True
    except Exception:
        return False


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

    s3.put_object(Bucket=config.BUCKET, Key=key, Body=data)
    return key


def list_files():
    files = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.BUCKET, Prefix=config.RAW_FOLDER):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/"):
                continue
            size = round(obj["Size"] / 1024 / 1024, 2)
            files.append({"key": obj["Key"], "label": f"{obj['Key'][4:]} ({size} MB)"})
    return files


def list_prepared():
    # every prepare job that finished has a prepared/ folder with parquet files
    result = []
    for job in get_jobs():
        if job["task"] == "prepare" and job["status"] == "completed":
            key = f"{config.OUTPUT_FOLDER}{job['run_id']}/prepared/"
            result.append({"key": key, "label": f"prepared from {job['dataset']} ({job['run_id']})"})
    return result


def get_columns(key):
    # read the first line only to get the column names (parquet -> empty list)
    if not key.lower().endswith((".csv", ".json")):
        return []
    obj = s3.get_object(Bucket=config.BUCKET, Key=key, Range="bytes=0-65535")
    lines = obj["Body"].read().decode("utf-8", errors="ignore").splitlines()
    if not lines:
        return []
    first = lines[0].lstrip("﻿")
    if key.lower().endswith(".csv"):
        return [c.strip().strip('"') for c in first.split(",")]
    try:
        return list(json.loads(first).keys())
    except Exception:
        return []


def glue_to_status(state):
    if state in ["STARTING", "WAITING"]:
        return "queued"
    if state in ["RUNNING", "STOPPING"]:
        return "running"
    if state == "SUCCEEDED":
        return "completed"
    return "failed"


def start_job(run_id, dataset, task, executors, params=None, attempt=""):
    if executors not in config.EXECUTORS:
        raise Exception("executors must be 1, 2, 4 or 8")

    running = refresh_jobs()
    if running >= config.MAX_RUNNING_JOBS:
        raise Exception(f"there are already {running} jobs running, wait until one finishes")

    output_path = f"s3://{config.BUCKET}/{config.OUTPUT_FOLDER}{run_id}/"
    args = {
        "--input_path": f"s3://{config.BUCKET}/{dataset}",
        "--output_path": output_path,
        "--task": task,
        "--run_id": run_id,
    }
    if params:
        for k, v in params.items():
            if v is not None and v != "":
                args[k] = str(v)

    table.put_item(Item={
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
    })

    try:
        # glue needs one more worker for the driver
        resp = glue.start_job_run(
            JobName=config.GLUE_JOB,
            Arguments=args,
            WorkerType=config.WORKER_TYPE,
            NumberOfWorkers=executors + 1,
        )
    except Exception as e:
        table.update_item(
            Key={"run_id": run_id},
            UpdateExpression="SET #s = :s, error_message = :e",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":s": "failed", ":e": str(e)},
        )
        raise

    glue_id = resp["JobRunId"]
    table.update_item(
        Key={"run_id": run_id},
        UpdateExpression="SET #s = :s, glue_run_id = :g",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": "queued", ":g": glue_id},
    )
    return glue_id


def update_job(job):
    run = glue.get_job_run(JobName=config.GLUE_JOB, RunId=job["glue_run_id"])["JobRun"]
    status = glue_to_status(run.get("JobRunState"))
    started = str(run.get("StartedOn", ""))
    finished = str(run.get("CompletedOn", ""))
    table.update_item(
        Key={"run_id": job["run_id"]},
        UpdateExpression="SET #s = :s, started_on = :a, completed_on = :b, glue_execution_time = :t, error_message = :e",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={
            ":s": status,
            ":a": started,
            ":b": finished,
            ":t": run.get("ExecutionTime", 0),
            ":e": run.get("ErrorMessage", ""),
        },
    )
    return status


def refresh_jobs():
    running = 0
    for job in get_jobs():
        if job["status"] in ["queued", "running"] and job.get("glue_run_id"):
            if update_job(job) in ["queued", "running"]:
                running += 1
    return running


def get_jobs():
    resp = table.scan()
    jobs = resp["Items"]
    while "LastEvaluatedKey" in resp:
        resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        jobs += resp["Items"]
    jobs.sort(key=lambda j: j["submitted_at"], reverse=True)
    return jobs


def list_outputs(run_id):
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.BUCKET, Prefix=f"{config.OUTPUT_FOLDER}{run_id}/"):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            name = k.split("/")[-1]
            # skip the spark part files and the prepared parquet
            if "/prepared/" in k or name.startswith("part-") or name.startswith("_") or name == "":
                continue
            keys.append(k)
    return keys


def read_json(key):
    obj = s3.get_object(Bucket=config.BUCKET, Key=key)
    return json.loads(obj["Body"].read())


def read_bytes(key):
    return s3.get_object(Bucket=config.BUCKET, Key=key)["Body"].read()


def download_link(key):
    return s3.generate_presigned_url(
        "get_object", Params={"Bucket": config.BUCKET, "Key": key}, ExpiresIn=900
    )
