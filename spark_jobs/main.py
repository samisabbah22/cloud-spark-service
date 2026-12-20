import sys

from pyspark.sql import SparkSession

from spark_jobs.utils import load_data, parse_args

TASKS = ["profile", "prepare", "supervised", "kmeans", "fpgrowth", "aggregation"]


def main():
    args = parse_args(sys.argv[1:])
    for name in ["input_path", "output_path", "task", "run_id"]:
        if not args.get(name):
            raise ValueError("missing argument --" + name)

    task = args["task"]
    if task not in TASKS:
        raise ValueError("unknown task: " + task)

    spark = SparkSession.builder.appName("job-" + args["run_id"]).getOrCreate()
    # same rules as spark 3.5 on every platform (databricks serverless has ansi on by default,
    # then a bad date or number stops the job instead of becoming null)
    spark.conf.set("spark.sql.ansi.enabled", "false")
    df = load_data(spark, args["input_path"])
    out = args["output_path"]

    # speedup test on databricks serverless: we can't choose the workers there, so the app sends
    # --parallelism N and the data is split into N parts = at most N tasks run at the same time
    if args.get("parallelism"):
        n = int(args["parallelism"])
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        df = df.repartition(n)

    # import only the file of the task we need
    if task == "profile":
        from spark_jobs.profile_prepare import run_profile
        run_profile(df, out, args)
    elif task == "prepare":
        from spark_jobs.profile_prepare import run_prepare
        run_prepare(df, out, args)
    elif task == "supervised":
        from spark_jobs.supervised import run_supervised
        run_supervised(df, out, args)
    elif task == "kmeans":
        from spark_jobs.clustering import run_kmeans
        run_kmeans(df, out, args)
    elif task == "fpgrowth":
        from spark_jobs.fpgrowth import run_fpgrowth
        run_fpgrowth(df, out, args)
    elif task == "aggregation":
        from spark_jobs.aggregation import run_aggregation
        run_aggregation(df, out, args)

    try:
        spark.stop()
    except Exception:
        pass  # databricks serverless does not let a job stop the shared session


if __name__ == "__main__":
    main()
