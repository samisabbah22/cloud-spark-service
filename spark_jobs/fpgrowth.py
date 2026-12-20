import time

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

from spark_jobs.utils import check_columns, save_json


def find_column(df, names):
    for c in df.columns:
        if c.lower() in names:
            return c
    return None


def pair_rules(baskets, min_support, min_confidence):
    # support of one item = baskets with it / all baskets; rules only between 2 items
    total = baskets.count()
    pairs = baskets.select("basket", F.explode("items").alias("item"))
    single = pairs.groupBy("item").agg(F.count("*").alias("freq")).filter(F.col("freq") >= min_support * total)
    pairs = pairs.join(single.select("item"), "item")

    a = pairs.withColumnRenamed("item", "a")
    b = pairs.withColumnRenamed("item", "b")
    both = a.join(b, "basket").filter(F.col("a") < F.col("b"))
    both = both.groupBy("a", "b").agg(F.count("*").alias("freq")).filter(F.col("freq") >= min_support * total)

    itemsets = []
    for r in single.orderBy(F.desc("freq")).limit(10).collect():
        itemsets.append({"items": [r["item"]], "freq": r["freq"]})
    for r in both.orderBy(F.desc("freq")).limit(10).collect():
        itemsets.append({"items": [r["a"], r["b"]], "freq": r["freq"]})
    itemsets.sort(key=lambda x: -x["freq"])

    # both directions: a -> b and b -> a
    s1 = single.select(F.col("item").alias("x"), F.col("freq").alias("x_freq"))
    s2 = single.select(F.col("item").alias("y"), F.col("freq").alias("y_freq"))
    one = both.select(F.col("a").alias("x"), F.col("b").alias("y"), "freq")
    two = both.select(F.col("b").alias("x"), F.col("a").alias("y"), "freq")
    r = one.unionByName(two).join(s1, "x").join(s2, "y")
    r = r.withColumn("confidence", F.col("freq") / F.col("x_freq"))
    r = r.withColumn("lift", F.col("confidence") / (F.col("y_freq") / F.lit(total)))
    r = r.filter(F.col("confidence") >= min_confidence)

    rules = []
    for row in r.orderBy(F.desc("lift")).limit(20).collect():
        rules.append({
            "antecedent": [row["x"]],
            "consequent": [row["y"]],
            "confidence": round(row["confidence"], 4),
            "lift": round(row["lift"], 4),
        })
    return itemsets, rules


def run_fpgrowth(df, output_path, args):
    start = time.time()
    invoice_col = args.get("invoice_col") or find_column(df, ["invoiceno", "invoice", "order_id", "transaction_id"])
    item_col = args.get("item_col") or find_column(df, ["stockcode", "item", "product", "description"])
    if not invoice_col or not item_col:
        raise ValueError("choose the invoice column and the item column in the Analytics page")
    check_columns(df, [invoice_col, item_col])

    min_support = float(args.get("min_support") or 0.02)
    min_confidence = float(args.get("min_confidence") or 0.3)

    # كل فاتورة بتصير سلة فيها المنتجات بدون تكرار
    baskets = df.select(F.col(invoice_col).cast("string").alias("basket"), F.col(item_col).cast("string").alias("item"))
    baskets = baskets.dropna().groupBy("basket").agg(F.collect_set("item").alias("items"))

    method = "fpgrowth"
    try:
        if args.get("rules_method") == "pairs":
            raise Exception("pair rules asked with --rules_method pairs")
        model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence).fit(baskets)
        itemsets = []
        for r in model.freqItemsets.orderBy(F.desc("freq")).limit(20).collect():
            itemsets.append({"items": r["items"], "freq": r["freq"]})

        rules = []
        for r in model.associationRules.orderBy(F.desc("lift")).limit(20).collect():
            rules.append({
                "antecedent": r["antecedent"],
                "consequent": r["consequent"],
                "confidence": round(r["confidence"], 4),
                "lift": round(r["lift"], 4),
            })
    except Exception as e:
        # databricks serverless does not support the FPGrowth model, so we find the same kind of
        # rules (item A -> item B) with normal spark joins and counts
        print("FPGrowth is not available here, using pair rules instead:", str(e)[:200])
        method = "pair rules (FPGrowth not supported on this platform)"
        itemsets, rules = pair_rules(baskets, min_support, min_confidence)

    result = {
        "run_id": args["run_id"],
        "task": "fpgrowth",
        "invoice_col": invoice_col,
        "item_col": item_col,
        "baskets": baskets.count(),
        "method": method,
        "min_support": min_support,
        "min_confidence": min_confidence,
        "top_itemsets": itemsets,
        "top_rules": rules,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "metrics.json", result)
    print(result)
