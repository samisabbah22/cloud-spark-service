import os

# "local" runs the spark jobs on this pc with pyspark (no AWS needed)
# "aws" runs them on Glue and keeps the files in S3 and the jobs in DynamoDB
MODE = os.environ.get("CSS_MODE", "local").lower()

REGION = "eu-north-1"
BUCKET = os.environ.get("CSS_BUCKET", "cloud-spark-iugaza-2026")
TABLE_NAME = "cloud-spark-jobs"
GLUE_JOB = "cloud-spark-analytics"
WORKER_TYPE = "G.1X"

RAW_FOLDER = "raw/"
OUTPUT_FOLDER = "outputs/"

# حدود عشان ما تطلع الفاتورة عالية
MAX_UPLOAD_MB = 200
MAX_RUNNING_JOBS = 2
EXECUTORS = [1, 2, 4, 8]

# password for the app (set it on the server)
APP_PASSWORD = os.environ.get("CSS_APP_PASSWORD", "")
