# databricks runs this file (python script task); the spark_jobs folder is uploaded next to it
# by infra/databricks_setup.py, and --code_dir tells python where that folder is
#
# with CSS_S3_DIRECT=yes the app also sends --s3_bucket, --s3_region, --s3_scope, --s3_input and --s3_output:
#   1. before spark: the input is copied from S3 to the volume (skipped if the same file is already there)
#   2. spark reads the volume copy and writes outputs/<run_id>/ in the volume
#   3. after spark: the output folder is copied to S3
# all of this happens inside Databricks (cloud to cloud). the copy is NOT part of the spark time
# ("seconds" in the results), only of the whole job time. the AWS keys come from the Databricks
# secret scope (infra/databricks_setup.py --s3direct puts them there), never from the job parameters.
import os
import shutil
import sys
import time

S3_ARGS = ["--s3_bucket", "--s3_region", "--s3_scope", "--s3_input", "--s3_output"]


def take_args():
    # remove our own arguments so spark_jobs only sees its arguments
    found = {}
    argv = sys.argv[1:]
    rest = []
    i = 0
    while i < len(argv):
        if argv[i] in S3_ARGS and i + 1 < len(argv):
            found[argv[i][len("--s3_"):]] = argv[i + 1]  # --s3_bucket -> "bucket"
            i += 2
        else:
            rest.append(argv[i])
            i += 1
    sys.argv = sys.argv[:1] + rest
    return found


def arg_value(name):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else ""


def s3_client(s3):
    import boto3
    from botocore.config import Config
    try:
        from databricks.sdk.runtime import dbutils
        key_id = dbutils.secrets.get(s3["scope"], "aws_access_key_id")
        secret = dbutils.secrets.get(s3["scope"], "aws_secret_access_key")
    except Exception as e:
        raise Exception(f"could not read the AWS keys from the secret scope '{s3['scope']}' "
                        f"(run: uv run python infra/databricks_setup.py --s3direct): {e}")
    return boto3.client("s3", region_name=s3["region"], aws_access_key_id=key_id, aws_secret_access_key=secret,
                        config=Config(connect_timeout=20, read_timeout=120,
                                      retries={"max_attempts": 5, "mode": "standard"}))


def s3_to_volume(client, bucket, key, volume_path):
    # a file, or a folder like outputs/<id>/prepared/ (the parquet of the prepare task)
    if key.endswith("/"):
        keys = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key):
            keys += [(o["Key"], o["Size"]) for o in page.get("Contents", []) if not o["Key"].endswith("/")]
        if not keys:
            raise Exception(f"nothing in s3://{bucket}/{key}")
    else:
        keys = [(key, client.head_object(Bucket=bucket, Key=key)["ContentLength"])]
    copied = 0
    for k, size in keys:
        target = volume_path.rstrip("/") + "/" + k[len(key):] if key.endswith("/") else volume_path
        if os.path.exists(target) and os.path.getsize(target) == size:
            continue  # the same file is already in the volume
        os.makedirs(os.path.dirname(target), exist_ok=True)
        body = client.get_object(Bucket=bucket, Key=k)["Body"]
        with open(target, "wb") as f:  # written in order: volumes don't like random writes
            shutil.copyfileobj(body, f, 8 * 1024 * 1024)
        copied += size
    return copied


def volume_to_s3(client, bucket, folder, prefix):
    count = 0
    for root, _, files in os.walk(folder):
        for name in files:
            path = os.path.join(root, name)
            key = prefix.rstrip("/") + "/" + os.path.relpath(path, folder).replace(os.sep, "/")
            with open(path, "rb") as f:
                client.put_object(Bucket=bucket, Key=key, Body=f.read())
            count += 1
    return count


if "--code_dir" in sys.argv:
    sys.path.insert(0, sys.argv[sys.argv.index("--code_dir") + 1])

s3 = take_args()
client = None
if s3.get("bucket"):
    client = s3_client(s3)
    t = time.time()
    n = s3_to_volume(client, s3["bucket"], s3["input"], arg_value("--input_path"))
    print(f"S3 -> volume: {n / 1024 / 1024:.2f} MB copied in {time.time() - t:.1f}s "
          f"(0 = the same file was already there)", flush=True)

from spark_jobs.main import main  # noqa: E402

main()

if client is not None:
    t = time.time()
    n = volume_to_s3(client, s3["bucket"], arg_value("--output_path"), s3["output"])
    print(f"volume -> S3: {n} files copied to s3://{s3['bucket']}/{s3['output']} in {time.time() - t:.1f}s", flush=True)
