# a tiny job that runs ON Databricks: can serverless reach our S3 bucket?
# infra/databricks_setup.py --s3direct uploads it and runs it, you don't run it yourself
import sys
import time

bucket, region, scope = sys.argv[1], sys.argv[2], sys.argv[3]
t = time.time()
try:
    import urllib.request
    import urllib.error
    try:
        urllib.request.urlopen(f"https://s3.{region}.amazonaws.com", timeout=15)
    except urllib.error.HTTPError as e:
        pass  # any http answer (even 403) means the network reaches S3
    print(f"NETWORK OK: reached s3.{region}.amazonaws.com in {time.time() - t:.1f}s", flush=True)
except Exception as e:
    raise SystemExit(f"NETWORK BLOCKED: Databricks can't reach s3.{region}.amazonaws.com: {e}")

from databricks.sdk.runtime import dbutils  # noqa: E402
import boto3  # noqa: E402

key_id = dbutils.secrets.get(scope, "aws_access_key_id")
secret = dbutils.secrets.get(scope, "aws_secret_access_key")
s3 = boto3.client("s3", region_name=region, aws_access_key_id=key_id, aws_secret_access_key=secret)
keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix="raw/", MaxKeys=5).get("Contents", [])]
print(f"S3 OK: listed s3://{bucket}/raw/ -> {keys}", flush=True)
