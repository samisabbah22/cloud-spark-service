import json
import os

NUMBER_TYPES = ["int", "bigint", "smallint", "tinyint", "double", "float", "decimal"]


def parse_args(argv):
    # glue sends the arguments like: --task kmeans --run_id 123 ...
    args = {}
    i = 0
    while i < len(argv):
        if argv[i].startswith("--"):
            name = argv[i][2:]
            if "=" in name:
                name, value = name.split("=", 1)
            elif i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                value = argv[i + 1]
                i += 1
            else:
                value = ""
            args[name] = value
        i += 1
    return args


def to_list(text):
    if not text:
        return []
    return [x.strip() for x in text.split(",") if x.strip() != ""]


def is_number(spark_type):
    return spark_type.split("(")[0] in NUMBER_TYPES


def numeric_columns(df, skip=None):
    return [name for name, t in df.dtypes if is_number(t) and name != skip]


def check_columns(df, cols):
    for c in cols:
        if c not in df.columns:
            raise ValueError(f"column {c} is not in the dataset")


def load_data(spark, path):
    p = path.lower().rstrip("/")
    if p.endswith(".parquet") or p.endswith("/prepared"):
        return spark.read.parquet(path)
    if p.endswith(".json"):
        return spark.read.json(path)
    return spark.read.csv(path, header=True, inferSchema=True)


def save_json(output_path, filename, data):
    text = json.dumps(data, indent=2, default=str)
    if output_path.startswith("s3://"):
        import boto3  # only needed on glue, databricks does not have it
        bucket, _, prefix = output_path[5:].partition("/")
        key = prefix.rstrip("/") + "/" + filename if prefix.strip("/") else filename
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))
    else:
        # local folder, or /Volumes/... on databricks (volumes work like normal folders there)
        os.makedirs(output_path, exist_ok=True)
        with open(os.path.join(output_path, filename), "w") as f:
            f.write(text)


def cache_if_possible(df):
    # databricks serverless does not allow df.cache(), the job still works without it (only slower)
    try:
        return df.cache()
    except Exception:
        return df


def partition_count(df):
    # df.rdd does not exist on databricks serverless (spark connect), this works everywhere
    from pyspark.sql import functions as F
    return df.select(F.spark_partition_id().alias("p")).distinct().count()
