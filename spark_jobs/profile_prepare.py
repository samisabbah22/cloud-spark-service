import time

from pyspark.sql import functions as F

from spark_jobs.utils import numeric_columns, partition_count, save_json, to_list


def run_profile(df, output_path, args):
    start = time.time()
    total = df.count()

    # count the missing values and distinct values of all columns in one go
    exprs = []
    for c in df.columns:
        exprs.append(F.count(F.when(F.col(c).isNull(), 1)).alias(c + "_missing"))
        exprs.append(F.approx_count_distinct(c).alias(c + "_distinct"))
    counts = df.agg(*exprs).collect()[0]

    columns = []
    for name, t in df.dtypes:
        missing = counts[name + "_missing"]
        columns.append({
            "name": name,
            "type": t,
            "missing": missing,
            "missing_pct": round(missing * 100 / total, 2) if total > 0 else 0,
            "distinct": counts[name + "_distinct"],
        })

    stats = {}
    nums = numeric_columns(df)
    if nums:
        summary = df.select(nums).summary("min", "50%", "mean", "max").collect()
        for c in nums:
            stats[c] = {row["summary"]: row[c] for row in summary}

    result = {
        "run_id": args["run_id"],
        "task": "profile",
        "rows": total,
        "columns": len(df.columns),
        "partitions": partition_count(df),
        "columns_info": columns,
        "numeric_stats": stats,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "profile.json", result)
    print(result)


def run_prepare(df, output_path, args):
    start = time.time()
    ops = to_list(args.get("prep_ops")) or ["dropna", "dedupe"]
    rows_before = df.count()

    dropped_columns = []
    for op in ops:
        if op == "dropna":
            # a column that is empty in every row (like an empty column at the end of a csv) would make
            # dropna remove all the rows, so we remove these columns first
            counts = df.select([F.count(F.col(c)).alias(c) for c in df.columns]).collect()[0]
            dropped_columns = [c for c in df.columns if counts[c] == 0]
            if dropped_columns:
                df = df.drop(*dropped_columns)
            df = df.dropna()
        elif op == "dedupe":
            df = df.dropDuplicates()
        elif op == "filter_invalid":
            # الأرقام السالبة بالأسعار والكميات غلط فبنشيلها
            for c in numeric_columns(df):
                if c.lower() in ["quantity", "unitprice", "price", "fare_amount", "trip_distance"]:
                    df = df.filter(F.col(c) >= 0)
                df = df.filter(~F.isnan(F.col(c)) | F.col(c).isNull())
        else:
            raise ValueError("unknown operation " + op)

    prepared_path = output_path.rstrip("/") + "/prepared/"
    df.write.mode("overwrite").parquet(prepared_path)
    rows_after = df.sparkSession.read.parquet(prepared_path).count()

    result = {
        "run_id": args["run_id"],
        "task": "prepare",
        "ops": ops,
        "rows_before": rows_before,
        "rows_after": rows_after,
        "removed": rows_before - rows_after,
        "dropped_columns": dropped_columns,
        "prepared_path": prepared_path,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "prepare_summary.json", result)
    print(result)
