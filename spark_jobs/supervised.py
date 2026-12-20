import time

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from spark_jobs.utils import cache_if_possible, check_columns, is_number, numeric_columns, save_json, to_list


def run_supervised(df, output_path, args):
    start = time.time()

    label = args.get("label_col")
    if not label:
        label = "label" if "label" in df.columns else df.columns[-1]
    features = to_list(args.get("feature_cols")) or numeric_columns(df, skip=label)
    features = [c for c in features if c != label]
    check_columns(df, features + [label])
    types = dict(df.dtypes)
    for c in features:
        if not is_number(types[c]):
            raise ValueError(f"feature {c} is not a number")
    if not features:
        raise ValueError("no numeric feature columns")

    trees = int(args.get("num_trees") or 30)
    depth = int(args.get("max_depth") or 8)

    data = df.select([F.col(c).cast("double") for c in features] + [F.col(label).cast("string")]).dropna()

    # the label can be text so we change it to numbers 0,1,2..
    indexer = StringIndexer(inputCol=label, outputCol="label_idx").fit(data)
    classes = indexer.labels
    if len(classes) < 2:
        raise ValueError("the label needs at least 2 different values")
    data = indexer.transform(data)
    data = VectorAssembler(inputCols=features, outputCol="features").transform(data)

    train, test = data.randomSplit([0.8, 0.2], seed=42)
    train = cache_if_possible(train)

    rf = RandomForestClassifier(featuresCol="features", labelCol="label_idx", numTrees=trees, maxDepth=depth, seed=42)
    rf_model = rf.fit(train)
    rf_pred = rf_model.transform(test)

    lr = LogisticRegression(featuresCol="features", labelCol="label_idx", maxIter=20)
    lr_pred = lr.fit(train).transform(test)

    acc = MulticlassClassificationEvaluator(labelCol="label_idx", metricName="accuracy")
    f1 = MulticlassClassificationEvaluator(labelCol="label_idx", metricName="f1")
    rf_auc = None
    if len(classes) == 2:
        rf_auc = round(BinaryClassificationEvaluator(labelCol="label_idx").evaluate(rf_pred), 4)

    importances = {}
    for name, value in zip(features, rf_model.featureImportances.toArray()):
        importances[name] = round(float(value), 4)

    result = {
        "run_id": args["run_id"],
        "task": "supervised",
        "label": label,
        "classes": classes,
        "features": features,
        "trees": trees,
        "depth": depth,
        "rf_accuracy": round(acc.evaluate(rf_pred), 4),
        "rf_f1": round(f1.evaluate(rf_pred), 4),
        "rf_auc": rf_auc,
        "lr_accuracy": round(acc.evaluate(lr_pred), 4),
        "feature_importances": importances,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "metrics.json", result)
    print(result)
