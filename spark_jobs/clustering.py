import time

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from spark_jobs.utils import cache_if_possible, check_columns, is_number, numeric_columns, save_json, to_list


def run_kmeans(df, output_path, args):
    start = time.time()
    features = to_list(args.get("feature_cols")) or numeric_columns(df)
    if not features:
        raise ValueError("kmeans needs numeric columns")
    check_columns(df, features)
    # kmeans only works with numbers: a text column (like a category) becomes empty when we cast it,
    # and then dropna removes every row. so we skip the text columns and say which ones in the result
    types = dict(df.dtypes)
    skipped = [c for c in features if not is_number(types[c])]
    features = [c for c in features if is_number(types[c])]
    if not features:
        raise ValueError(f"kmeans needs numeric feature columns, these are text: {', '.join(skipped)}")

    k_values = [int(k) for k in to_list(args.get("k_values"))] or [3, 4, 5, 6]
    max_iter = int(args.get("max_iter") or 20)

    total = df.count()
    data = df.select([F.col(c).cast("double") for c in features]).dropna()
    rows = data.count()
    if rows < 3:
        raise ValueError(f"not enough rows for kmeans: only {rows} of {total} rows have a number in all the feature "
                         f"columns ({', '.join(features)}). Choose other feature columns (text columns don't work)")
    k_values = [k for k in k_values if 2 <= k < rows]
    if not k_values:
        raise ValueError(f"the k values must be between 2 and {rows - 1}")

    data = VectorAssembler(inputCols=features, outputCol="raw").transform(data)
    # لازم نعمل scaling عشان الأعمدة الكبيرة ما تغطي على الصغيرة
    data = StandardScaler(inputCol="raw", outputCol="features", withMean=True).fit(data).transform(data)
    data = cache_if_possible(data)

    evaluator = ClusteringEvaluator(featuresCol="features")
    scores = {}
    best_k = None
    best_score = -1
    best_centers = []
    for k in k_values:
        model = KMeans(featuresCol="features", k=k, maxIter=max_iter, seed=42).fit(data)
        score = round(evaluator.evaluate(model.transform(data)), 4)
        scores[str(k)] = score
        print("k =", k, "silhouette =", score)
        if score > best_score:
            best_k = k
            best_score = score
            best_centers = [[round(float(x), 4) for x in c] for c in model.clusterCenters()]

    result = {
        "run_id": args["run_id"],
        "task": "kmeans",
        "features": features,
        "skipped_columns": skipped,
        "rows_used": rows,
        "max_iter": max_iter,
        "scores_by_k": scores,
        "best_k": best_k,
        "best_silhouette": best_score,
        "centers": best_centers,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "metrics.json", result)
    print(result)
