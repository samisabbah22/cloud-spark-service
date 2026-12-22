# the charts and tables for the results, used by the Home page (the run you are doing now)
# and by the Results page (old runs)
import json

import pandas as pd
import plotly.express as px
import streamlit as st

import backend

ORDER = ["profile", "prepare", "supervised", "kmeans", "fpgrowth", "aggregation"]
TITLES = {
    "profile": "Profile (info about the data)",
    "prepare": "Prepare (cleaning)",
    "supervised": "Classification (random forest vs logistic regression)",
    "kmeans": "Clustering (KMeans)",
    "fpgrowth": "Frequent itemsets (FPGrowth)",
    "aggregation": "Time aggregation",
}
ACTIVE = ["waiting", "submitting", "queued", "running"]
DAYS = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed", 5: "Thu", 6: "Fri", 7: "Sat"}
ICONS = {"waiting": "⏳", "submitting": "🔄", "queued": "🔄", "running": "🔄", "completed": "✅", "failed": "❌"}


def seconds_of(job):
    # dynamodb gives Decimal and old jobs may not have it
    try:
        return float(job.get("glue_execution_time") or 0)
    except Exception:
        return 0.0


@st.cache_data(show_spinner=False)
def load_result(run_id):
    # the result of a finished job never changes, so we download it only one time
    for key in backend.list_outputs(run_id):
        if key.endswith(".json"):
            return backend.read_json(key)
    return None


def chart(fig, key):
    # the same chart can show for 1, 2, 4 and 8 executors, so every chart needs its own key
    st.plotly_chart(fig, use_container_width=True, key=key)


# ---------------- one result for each task ----------------
def show_profile(data, key):
    a, b, c = st.columns(3)
    a.metric("Rows", f"{data['rows']:,}")
    b.metric("Columns", data["columns"])
    c.metric("Partitions", data["partitions"])

    cols = pd.DataFrame(data["columns_info"])
    left, right = st.columns(2)
    with left:
        chart(px.bar(cols, x="name", y="missing_pct", title="Missing values (%) per column",
                     labels={"name": "column", "missing_pct": "missing %"}), key + "missing")
    with right:
        chart(px.bar(cols, x="name", y="distinct", title="Distinct values per column",
                     labels={"name": "column"}), key + "distinct")
    st.dataframe(cols, hide_index=True, use_container_width=True, key=key + "cols")
    if data["numeric_stats"]:
        st.write("Numeric columns:")
        stats = pd.DataFrame(data["numeric_stats"]).T.rename(columns={"50%": "median"})
        st.dataframe(stats, use_container_width=True, key=key + "stats")


def show_prepare(data, key):
    a, b, c = st.columns(3)
    a.metric("Rows before", f"{data['rows_before']:,}")
    b.metric("Rows after", f"{data['rows_after']:,}")
    removed_pct = round(data["removed"] * 100 / data["rows_before"], 2) if data["rows_before"] else 0
    c.metric("Removed", f"{data['removed']:,}", f"-{removed_pct}%", delta_color="inverse")
    st.write("Operations:", ", ".join(data["ops"]))
    if data.get("dropped_columns"):
        st.write("Empty columns removed:", ", ".join(data["dropped_columns"]))
    if data["rows_after"] == 0:
        st.error("The cleaning removed all the rows, the next tasks will fail. Try other cleaning operations.")
    rows = pd.DataFrame({"": ["before", "after"], "rows": [data["rows_before"], data["rows_after"]]})
    chart(px.bar(rows, x="", y="rows", title="Rows before and after cleaning"), key + "rows")


def show_supervised(data, key):
    a, b, c, d = st.columns(4)
    a.metric("Random forest accuracy", data["rf_accuracy"])
    b.metric("Random forest F1", data["rf_f1"])
    c.metric("Random forest AUC", data["rf_auc"] if data.get("rf_auc") is not None else "-")
    d.metric("Logistic regression accuracy", data["lr_accuracy"])
    st.write(f"Label **{data['label']}** with {len(data['classes'])} classes: {', '.join(map(str, data['classes']))}. "
             f"Features: {', '.join(data['features'])}. "
             f"Random forest with {data['trees']} trees and max depth {data['depth']}, 80% train / 20% test.")

    left, right = st.columns(2)
    models = pd.DataFrame({"model": ["Random forest", "Logistic regression"],
                           "accuracy": [data["rf_accuracy"], data["lr_accuracy"]]})
    with left:
        chart(px.bar(models, x="model", y="accuracy", text="accuracy", title="Accuracy of the two models",
                     range_y=[0, 1]), key + "acc")
    imp = pd.DataFrame(list(data["feature_importances"].items()), columns=["feature", "importance"])
    with right:
        chart(px.bar(imp.sort_values("importance"), x="importance", y="feature", orientation="h",
                     title="Feature importance (random forest)"), key + "imp")


def show_kmeans(data, key):
    a, b, c = st.columns(3)
    a.metric("Best k", data["best_k"])
    b.metric("Best silhouette", data["best_silhouette"])
    c.metric("Rows used", f"{data['rows_used']:,}")
    st.write("Features (scaled):", ", ".join(data["features"]))
    if data.get("skipped_columns"):
        st.warning("These columns are text, so KMeans did not use them: " + ", ".join(data["skipped_columns"]))

    left, right = st.columns(2)
    scores = pd.DataFrame(list(data["scores_by_k"].items()), columns=["k", "silhouette"])
    with left:
        chart(px.line(scores, x="k", y="silhouette", markers=True,
                      title="Silhouette score for each k (higher is better)"), key + "sil")
    centers = pd.DataFrame(data["centers"], columns=data["features"])
    centers.index = [f"cluster {i}" for i in range(len(centers))]
    with right:
        chart(px.imshow(centers, text_auto=True, aspect="auto", color_continuous_scale="RdBu_r",
                        title=f"Cluster centers for k = {data['best_k']} (scaled values)"), key + "centers")


def show_fpgrowth(data, key):
    a, b, c, d = st.columns(4)
    a.metric("Baskets", f"{data['baskets']:,}")
    b.metric("Itemsets found", len(data["top_itemsets"]))
    c.metric("Rules found", len(data["top_rules"]))
    d.metric("Min support / confidence", f"{data['min_support']} / {data['min_confidence']}")
    st.caption(f"Method: {data['method']} | basket column: {data['invoice_col']} | item column: {data['item_col']}")

    left, right = st.columns(2)
    if data["top_itemsets"]:
        items = pd.DataFrame(data["top_itemsets"])
        items["items"] = items["items"].apply(lambda x: " + ".join(map(str, x)))
        with left:
            chart(px.bar(items.head(15).sort_values("freq"), x="freq", y="items", orientation="h",
                         title="Most frequent itemsets"), key + "items")
    if data["top_rules"]:
        rules = pd.DataFrame(data["top_rules"])
        rules["rule"] = rules["antecedent"].apply(lambda x: " + ".join(map(str, x))) + " → " + \
            rules["consequent"].apply(lambda x: " + ".join(map(str, x)))
        with right:
            chart(px.scatter(rules, x="confidence", y="lift", hover_name="rule", size="lift",
                             title="Rules: confidence vs lift"), key + "rules")
        st.caption("lift > 1 means the items are bought together more than by chance")
        st.dataframe(rules[["rule", "confidence", "lift"]], hide_index=True, use_container_width=True,
                     key=key + "rulestable")
    else:
        st.info("No rules, try a smaller min support or min confidence")


def show_aggregation(data, key):
    df = pd.DataFrame(data["rows"])
    if len(df) == 0:
        st.info("No rows (the time column could not be read as a date?)")
        return
    df["day_name"] = df["day"].map(DAYS)
    a, b, c = st.columns(3)
    a.metric("Records", f"{int(df['count'].sum()):,}")
    b.metric(f"Total {data['value_col']}", f"{df['total'].sum():,.2f}")
    best = df.loc[df["total"].idxmax()]
    c.metric("Busiest time", f"{best['day_name']} {int(best['hour'])}:00")
    st.caption(f"Time column: {data['time_col']} | value column: {data['value_col']}")

    heat = df.pivot_table(index="day_name", columns="hour", values="total", aggfunc="sum")
    heat = heat.reindex([d for d in DAYS.values() if d in heat.index])
    chart(px.imshow(heat, aspect="auto", title=f"Total {data['value_col']} by day and hour",
                    labels={"x": "hour", "y": "day", "color": "total"}), key + "heat")
    left, right = st.columns(2)
    by_day = df.groupby(["day", "day_name"], as_index=False)[["count", "total"]].sum().sort_values("day")
    with left:
        chart(px.bar(by_day, x="day_name", y="total", title="Total by day of week", labels={"day_name": "day"}),
              key + "day")
    by_hour = df.groupby("hour", as_index=False)[["count", "total"]].sum()
    with right:
        chart(px.line(by_hour, x="hour", y="total", markers=True, title="Total by hour"), key + "hour")


SHOW = {
    "profile": show_profile,
    "prepare": show_prepare,
    "supervised": show_supervised,
    "kmeans": show_kmeans,
    "fpgrowth": show_fpgrowth,
    "aggregation": show_aggregation,
}


def show_job(job):
    # the result of one job (one task with one number of executors)
    if job["status"] == "failed":
        st.error(job.get("error_message") or "the job failed")
        return
    if job["status"] != "completed":
        st.info("Not finished yet")
        return
    data = load_result(job["run_id"])
    if data is None:
        st.warning("The job finished but there is no result file")
        return
    SHOW[job["task"]](data, job["run_id"])
    a, b = st.columns([1, 3])
    a.download_button("Download result (json)", json.dumps(data, indent=2), file_name=f"{job['run_id']}.json",
                      key=job["run_id"] + "download")
    if job.get("run_page_url"):
        b.markdown(f"[Open the run in Databricks]({job['run_page_url']})")


# ---------------- compare the executors ----------------
def comparison(steps):
    # one row for each number of executors: time, speedup and efficiency
    # speedup = time with the fewest executors / time with N executors, efficiency = speedup / (N / fewest)
    rows = []
    for s in sorted(steps, key=lambda s: s["executors"]):
        job = s.get("job") or {}
        rows.append({
            "executors": s["executors"],
            "status": ICONS.get(s["status"], "") + " " + s["status"],
            "started": (job.get("started_on") or "")[11:19],  # only the time, HH:MM:SS
            "ended": (job.get("completed_on") or "")[11:19],
            "seconds": seconds_of(job) if s["status"] == "completed" else None,
        })
    df = pd.DataFrame(rows)
    done = df[df["seconds"].fillna(0) > 0]
    df["speedup"] = None
    df["efficiency"] = None
    if len(done) > 0:
        base_n = done["executors"].iloc[0]
        base_t = done["seconds"].iloc[0]
        for i in done.index:
            speedup = base_t / df.loc[i, "seconds"]
            df.loc[i, "speedup"] = round(speedup, 2)
            df.loc[i, "efficiency"] = round(speedup / (df.loc[i, "executors"] / base_n), 2)
    return df


def show_step(task, steps, key):
    st.subheader(TITLES[task])
    table = comparison(steps)
    left, right = st.columns([3, 2])
    with left:
        st.dataframe(table, hide_index=True, use_container_width=True, key=key + task + "cmp")
    done = table[table["seconds"].fillna(0) > 0]
    if len(done) > 1:
        with right:
            fig = px.bar(done, x="executors", y="seconds", text="seconds", title="Run time by number of executors")
            fig.update_layout(height=260, margin={"t": 40, "b": 0}, xaxis_type="category")
            chart(fig, key + task + "time")

    steps = sorted(steps, key=lambda s: s["executors"])
    tabs = st.tabs([f"{ICONS.get(s['status'], '')} {s['executors']} executor{'s' if s['executors'] > 1 else ''}"
                    for s in steps])
    for tab, s in zip(tabs, steps):
        with tab:
            if s.get("job"):
                show_job(s["job"])
            elif s["status"] == "waiting":
                st.info("Waiting for the jobs before it")
            else:
                st.info("Starting...")


def show_efficiency(steps, key):
    rows = []
    for task in ORDER:
        task_steps = [s for s in steps if s["task"] == task]
        if task_steps:
            table = comparison(task_steps)
            table["task"] = task
            rows.append(table[table["speedup"].notna()])
    res = pd.concat(rows) if rows else pd.DataFrame()
    if len(res) == 0 or res["executors"].nunique() < 2:
        st.info("The speedup shows when a task finished with at least 2 different numbers of executors")
        return
    left, right = st.columns(2)
    with left:
        fig = px.line(res, x="executors", y="speedup", color="task", markers=True, title="Speedup")
        top = int(res["executors"].max())
        fig.add_scatter(x=[1, top], y=[1, top], mode="lines", line={"dash": "dash", "color": "gray"}, name="ideal")
        chart(fig, key + "speedup")
    with right:
        chart(px.line(res, x="executors", y="efficiency", color="task", markers=True,
                      title="Efficiency (1 = perfect)"), key + "eff")
    times = res.pivot_table(index="task", columns="executors", values="seconds")
    times.columns = [f"{c} exec (s)" for c in times.columns]
    eff = res.pivot_table(index="task", columns="executors", values="efficiency")
    eff.columns = [f"{c} exec efficiency" for c in eff.columns]
    st.dataframe(times.join(eff).reindex([t for t in ORDER if t in times.index]), use_container_width=True,
                 key=key + "efftable")


def show_attempt(steps, key):
    # all the steps of one run of the pipeline, in order, then the executors comparison for all of them
    for task in ORDER:
        task_steps = [s for s in steps if s["task"] == task]
        if task_steps:
            show_step(task, task_steps, key)
            st.divider()
    st.subheader("Executor efficiency (all tasks)")
    st.caption("Speedup = time with the fewest executors / time with N executors. Efficiency = speedup / N.")
    show_efficiency(steps, key)
