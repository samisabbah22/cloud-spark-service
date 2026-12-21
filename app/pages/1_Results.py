import pandas as pd
import plotly.express as px
import streamlit as st

import backend

st.set_page_config(page_title="Results - Cloud Spark Service", layout="wide")
st.title("Results")
DAYS = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed", 5: "Thu", 6: "Fri", 7: "Sat"}

ACTIVE = ["queued", "running"]
REFRESH_SECONDS = 10

try:
    jobs = backend.get_jobs()
except Exception as e:
    st.error(f"Could not load the jobs: {e}")
    st.stop()


# while a job is queued or running, check its status every 10 seconds by itself and reload the page
# when it finishes, so the results show up without clicking anything
@st.fragment(run_every=REFRESH_SECONDS)
def watch_jobs():
    try:
        backend.refresh_jobs()
        still_running = [j for j in backend.get_jobs() if j["status"] in ACTIVE]
    except Exception as e:
        st.error(f"Could not update the status: {e}")
        return
    if len(still_running) == 0:
        st.rerun()
    st.caption(f"{len(still_running)} job(s) still running, this page updates by itself every {REFRESH_SECONDS} seconds.")


if any(j["status"] in ACTIVE for j in jobs):
    watch_jobs()

if len(jobs) == 0:
    st.info("No jobs yet, run one from the Home page")
    st.stop()


def seconds_of(job):
    # dynamodb gives Decimal and old jobs may not have it
    try:
        return float(job.get("glue_execution_time") or 0)
    except Exception:
        return 0.0


# ---------------- one job ----------------
def show_profile(data):
    a, b, c = st.columns(3)
    a.metric("Rows", f"{data['rows']:,}")
    b.metric("Columns", data["columns"])
    c.metric("Partitions", data["partitions"])

    cols = pd.DataFrame(data["columns_info"])
    left, right = st.columns(2)
    left.plotly_chart(px.bar(cols, x="name", y="missing_pct", title="Missing values (%) per column",
                             labels={"name": "column", "missing_pct": "missing %"}), use_container_width=True)
    right.plotly_chart(px.bar(cols, x="name", y="distinct", title="Distinct values per column",
                              labels={"name": "column"}), use_container_width=True)
    st.subheader("Columns")
    st.dataframe(cols, hide_index=True, use_container_width=True)

    if data["numeric_stats"]:
        st.subheader("Numeric columns")
        stats = pd.DataFrame(data["numeric_stats"]).T.rename(columns={"50%": "median"})
        st.dataframe(stats, use_container_width=True)


def show_prepare(data):
    a, b, c = st.columns(3)
    a.metric("Rows before", f"{data['rows_before']:,}")
    b.metric("Rows after", f"{data['rows_after']:,}")
    removed_pct = round(data["removed"] * 100 / data["rows_before"], 2) if data["rows_before"] else 0
    c.metric("Removed", f"{data['removed']:,}", f"-{removed_pct}%", delta_color="inverse")
    st.write("Operations:", ", ".join(data["ops"]))
    chart = pd.DataFrame({"": ["before", "after"], "rows": [data["rows_before"], data["rows_after"]]})
    st.plotly_chart(px.bar(chart, x="", y="rows", title="Rows before and after cleaning"), use_container_width=True)
    st.success("The cleaned data is now in the dataset list on the Home page")


def show_supervised(data):
    a, b, c, d = st.columns(4)
    a.metric("Random forest accuracy", data["rf_accuracy"])
    b.metric("Random forest F1", data["rf_f1"])
    c.metric("Random forest AUC", data["rf_auc"] if data.get("rf_auc") is not None else "-")
    d.metric("Logistic regression accuracy", data["lr_accuracy"])
    st.write(f"Label **{data['label']}** with {len(data['classes'])} classes: {', '.join(map(str, data['classes']))}. "
             f"Random forest with {data['trees']} trees and max depth {data['depth']}, 80% train / 20% test.")

    left, right = st.columns(2)
    models = pd.DataFrame({"model": ["Random forest", "Logistic regression"],
                           "accuracy": [data["rf_accuracy"], data["lr_accuracy"]]})
    fig = px.bar(models, x="model", y="accuracy", text="accuracy", title="Accuracy of the two models", range_y=[0, 1])
    left.plotly_chart(fig, use_container_width=True)
    imp = pd.DataFrame(list(data["feature_importances"].items()), columns=["feature", "importance"])
    imp = imp.sort_values("importance")
    right.plotly_chart(px.bar(imp, x="importance", y="feature", orientation="h",
                              title="Feature importance (random forest)"), use_container_width=True)


def show_kmeans(data):
    a, b, c = st.columns(3)
    a.metric("Best k", data["best_k"])
    b.metric("Best silhouette", data["best_silhouette"])
    c.metric("Rows used", f"{data['rows_used']:,}")
    st.write("Features (scaled):", ", ".join(data["features"]))

    left, right = st.columns(2)
    scores = pd.DataFrame(list(data["scores_by_k"].items()), columns=["k", "silhouette"])
    fig = px.line(scores, x="k", y="silhouette", markers=True, title="Silhouette score for each k (higher is better)")
    left.plotly_chart(fig, use_container_width=True)
    centers = pd.DataFrame(data["centers"], columns=data["features"])
    centers.index = [f"cluster {i}" for i in range(len(centers))]
    fig = px.imshow(centers, text_auto=True, aspect="auto", color_continuous_scale="RdBu_r",
                    title=f"Cluster centers for k = {data['best_k']} (scaled values)")
    right.plotly_chart(fig, use_container_width=True)


def show_fpgrowth(data):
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
        items = items.head(15).sort_values("freq")
        left.plotly_chart(px.bar(items, x="freq", y="items", orientation="h", title="Most frequent itemsets"),
                          use_container_width=True)
    if data["top_rules"]:
        rules = pd.DataFrame(data["top_rules"])
        rules["rule"] = rules["antecedent"].apply(lambda x: " + ".join(map(str, x))) + " → " + \
            rules["consequent"].apply(lambda x: " + ".join(map(str, x)))
        fig = px.scatter(rules, x="confidence", y="lift", hover_name="rule", size="lift",
                         title="Rules: confidence vs lift")
        right.plotly_chart(fig, use_container_width=True)
        st.subheader("Rules")
        st.caption("lift > 1 means the items are bought together more than by chance")
        st.dataframe(rules[["rule", "confidence", "lift"]], hide_index=True, use_container_width=True)
    else:
        st.info("No rules, try a smaller min support or min confidence")


def show_aggregation(data):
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
    st.plotly_chart(px.imshow(heat, aspect="auto", title=f"Total {data['value_col']} by day and hour",
                              labels={"x": "hour", "y": "day", "color": "total"}), use_container_width=True)

    left, right = st.columns(2)
    by_day = df.groupby(["day", "day_name"], as_index=False)[["count", "total"]].sum().sort_values("day")
    left.plotly_chart(px.bar(by_day, x="day_name", y="total", title="Total by day of week",
                             labels={"day_name": "day"}), use_container_width=True)
    by_hour = df.groupby("hour", as_index=False)[["count", "total"]].sum()
    right.plotly_chart(px.line(by_hour, x="hour", y="total", markers=True, title="Total by hour"),
                       use_container_width=True)
    with st.expander("Table"):
        st.dataframe(df.drop(columns=["day_name"]), hide_index=True, use_container_width=True)


SHOW = {
    "profile": show_profile,
    "prepare": show_prepare,
    "supervised": show_supervised,
    "kmeans": show_kmeans,
    "fpgrowth": show_fpgrowth,
    "aggregation": show_aggregation,
}

tab1, tab2 = st.tabs(["Job results", "Executors comparison (speedup)"])

with tab1:
    labels = {j["run_id"]: f"{j['task']} | {j['executors']} executors | {j['status']} | {j['run_id']}" for j in jobs}
    run_id = st.selectbox("Job", list(labels.keys()), format_func=lambda r: labels[r])
    job = [j for j in jobs if j["run_id"] == run_id][0]

    a, b, c, d = st.columns(4)
    a.metric("Task", job["task"])
    b.metric("Status", job["status"])
    c.metric("Executors", job["executors"])
    d.metric("Run time (s)", seconds_of(job))
    st.caption("Dataset: " + job["dataset"])
    if job.get("run_page_url"):
        st.caption(f"[Open the run in Databricks]({job['run_page_url']})")

    if job["status"] == "failed":
        st.error(job.get("error_message") or "the job failed")
    elif job["status"] != "completed":
        st.info("The job is not finished yet, the page will show the results by itself when it is done")

    files = backend.list_outputs(run_id) if job["status"] == "completed" else []
    for key in files:
        name = key.split("/")[-1]
        if name.endswith(".json"):
            data = backend.read_json(key)
            st.divider()
            if data.get("task") in SHOW:
                SHOW[data["task"]](data)
            with st.expander("Raw result (" + name + ")"):
                st.json(data)

    if files:
        st.subheader("Download")
        for key in files:
            name = key.split("/")[-1]
            link = backend.download_link(key)
            if link:
                st.link_button("Download " + name, link)
            else:
                # local and databricks mode: no web link, so we send the file from here
                st.download_button("Download " + name, backend.read_bytes(key), file_name=name, key=key)

with tab2:
    st.write("Completed jobs of the same task on the same dataset, compared by the number of executors. "
             "Speedup = time with the fewest executors / time with N executors. Efficiency = speedup / N.")
    done = pd.DataFrame([{"task": j["task"], "dataset": j["dataset"], "executors": int(j["executors"]),
                          "seconds": seconds_of(j)} for j in jobs if j["status"] == "completed"])
    if len(done) > 0:
        done = done[done["seconds"] > 0]
    if len(done) == 0:
        st.info("No completed jobs yet")
        st.stop()

    rows = []
    for (task, dataset), g in done.groupby(["task", "dataset"]):
        avg = g.groupby("executors", as_index=False)["seconds"].mean().sort_values("executors")
        if len(avg) < 2:
            continue
        base_n = avg["executors"].iloc[0]
        base_t = avg["seconds"].iloc[0]
        for _, r in avg.iterrows():
            speedup = base_t / r["seconds"]
            rows.append({"task": task, "dataset": dataset, "executors": int(r["executors"]),
                         "avg_seconds": round(r["seconds"], 2), "runs": int((g["executors"] == r["executors"]).sum()),
                         "speedup": round(speedup, 2), "efficiency": round(speedup / (r["executors"] / base_n), 2)})

    if len(rows) == 0:
        st.info("Run the same task on the same dataset with at least 2 different executor counts to see the speedup")
        st.stop()

    res = pd.DataFrame(rows)
    res["name"] = res["task"] + " - " + res["dataset"].str.split("/").str[-1]
    left, right = st.columns(2)
    left.plotly_chart(px.line(res, x="executors", y="avg_seconds", color="name", markers=True,
                              title="Run time (seconds)"), use_container_width=True)
    fig = px.line(res, x="executors", y="speedup", color="name", markers=True, title="Speedup")
    fig.add_scatter(x=[1, 8], y=[1, 8], mode="lines", line={"dash": "dash", "color": "gray"}, name="ideal")
    right.plotly_chart(fig, use_container_width=True)
    st.dataframe(res.drop(columns=["name"]), hide_index=True, use_container_width=True)
