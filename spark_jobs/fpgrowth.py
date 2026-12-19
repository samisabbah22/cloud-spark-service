import time

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

from spark_jobs.utils import check_columns, save_json


def find_column(df, names):
    for c in df.columns:
        if c.lower() in names:
            return c
    return None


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

    result = {
        "run_id": args["run_id"],
        "task": "fpgrowth",
        "invoice_col": invoice_col,
        "item_col": item_col,
        "baskets": baskets.count(),
        "min_support": min_support,
        "min_confidence": min_confidence,
        "top_itemsets": itemsets,
        "top_rules": rules,
        "seconds": round(time.time() - start, 3),
    }
    save_json(output_path, "metrics.json", result)
    print(result)
