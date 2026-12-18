import time

from pyspark.sql import functions as F

from spark_jobs.utils import check_columns, numeric_columns, save_json


def run_aggregation(df, output_path, args):
    start = time.time()

    time_col = args.get("time_col")
    if not time_col:
        for name, t in df.dtypes:
            if t in ["timestamp", "date"] or "date" in name.lower() or "time" in name.lower():
                time_col = name
                break
    if not time_col:
        raise ValueError("could not find a time column, choose it in the Analytics page")

    value_col = args.get("value_col")
    if not value_col:
        nums = numeric_columns(df, skip=time_col)
        if not nums:
            raise ValueError("aggregation needs a numeric column")
        value_col = nums[0]
    check_columns(df, [time_col, value_col])

    data = df.withColumn("ts", F.to_timestamp(F.col(time_col))).dropna(subset=["ts"])
    data = data.withColumn("day", F.dayofweek("ts")).withColumn("hour", F.hour("ts"))
    grouped = data.groupBy("day", "hour").agg(
        F.count("*").alias("count"),
        F.round(F.sum(value_col), 4).alias("total"),
        F.round(F.avg(value_col), 4).alias("avg"),
    ).orderBy("day", "hour")

    rows = [r.asDict() for r in grouped.limit(200).collect()]

    result = {
        "run_id": args["run_id"],
        "task": "aggregation",
        "time_col": time_col,
        "value_col": value_col,
        "rows": rows,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "metrics.json", result)
    print(result)
