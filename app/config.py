import os


def setting(name, default=""):
    # environment variable first, then .streamlit/secrets.toml (Streamlit Community Cloud)
    if os.environ.get(name):
        return os.environ[name]
    try:
        import streamlit as st
        return str(st.secrets.get(name, default))
    except Exception:
        return default

# "local" runs the spark jobs on this pc with pyspark (no cloud needed)
# "aws" runs them on Glue and keeps the files in S3 and the jobs in DynamoDB
# "databricks" runs them on Databricks serverless and keeps the files and the jobs in a Unity Catalog volume
MODE = setting("CSS_MODE", "local").lower()

REGION = "eu-north-1"
BUCKET = setting("CSS_BUCKET", "cloud-spark-iugaza-2026")
TABLE_NAME = "cloud-spark-jobs"
GLUE_JOB = "cloud-spark-analytics"
WORKER_TYPE = "G.1X"

RAW_FOLDER = "raw/"
OUTPUT_FOLDER = "outputs/"

# حدود عشان ما تطلع الفاتورة عالية
MAX_UPLOAD_MB = 200
MAX_RUNNING_JOBS = int(setting("CSS_MAX_RUNNING_JOBS", "2"))
EXECUTORS = [1, 2, 4, 8]

# memory for spark in local mode (Streamlit Community Cloud has about 2.7 GB for everything)
SPARK_MEMORY = setting("CSS_SPARK_MEMORY", "1g")

# Databricks (CSS_MODE=databricks): set in the Streamlit secrets or by $HOME\cloud-spark-dbx-env.ps1 (see docs/DATABRICKS_RUN.md)
DBX_HOST = setting("CSS_DBX_HOST", "")          # https://dbc-xxxx.cloud.databricks.com
DBX_TOKEN = setting("CSS_DBX_TOKEN", "")        # personal access token (a password, never in git)
DBX_CATALOG = setting("CSS_DBX_CATALOG", "workspace")
DBX_SCHEMA = setting("CSS_DBX_SCHEMA", "default")
DBX_VOLUME = setting("CSS_DBX_VOLUME", "cloud_spark")
DBX_CODE_DIR = setting("CSS_DBX_CODE_DIR", "/Workspace/Shared/cloud-spark")
DBX_ENV_VERSION = setting("CSS_DBX_ENV_VERSION", "4")  # serverless environment 4 has Spark ML
# where the files and the job list are kept in databricks mode:
#   "s3"     = our S3 bucket (BUCKET above); databricks free edition can't read S3 itself, so the app copies
#              each input into the volume before the job and copies the results back to S3 after it
#   "volume" = only the databricks volume
STORAGE = setting("CSS_STORAGE", "volume").lower()
# keys of the IAM user cloud-spark-app (only S3 access to our bucket); empty = the normal aws login on this pc
AWS_ACCESS_KEY_ID = setting("CSS_AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = setting("CSS_AWS_SECRET_ACCESS_KEY", "")
# CSS_S3_DIRECT=yes: the job on Databricks reads the input from S3 and writes the results to S3 by itself
# (the AWS keys are kept in a Databricks secret scope, see infra/databricks_setup.py --s3direct)
S3_DIRECT = setting("CSS_S3_DIRECT", "no").lower() in ["yes", "true", "1"]
DBX_SECRET_SCOPE = setting("CSS_DBX_SECRET_SCOPE", "cloud-spark")
