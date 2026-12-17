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
    df = load_data(spark, args["input_path"])
    out = args["output_path"]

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

    spark.stop()


if __name__ == "__main__":
    main()
