# the speedup test: all the runs started by experiments/run_speedup.py, averaged over the repeats
# speedup = average time with 1 executor / average time with N, efficiency = speedup / N
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

import backend
import config

st.set_page_config(page_title="Speedup - Cloud Spark Service", layout="wide")
st.title("Speedup test (1, 2, 4 and 8 executors)")
st.caption("Databricks: serverless doesn't let us choose the machines, so N executors = N data partitions and "
           "N shuffle partitions. Local: pyspark local[N] = N real cpu cores of the pc. The runs come from "
           "experiments/run_speedup.py; the local ones show here after raw_runs.csv is pushed to git.")

RESULT_FILE = {"profile": "profile.json", "prepare": "prepare_summary.json"}


@st.cache_data(show_spinner=False)
def spark_seconds(run_id, task):
    # the time measured inside the spark script (without the start-up of the job); it never changes
    try:
        return float(backend.read_json(f"{config.OUTPUT_FOLDER}{run_id}/{RESULT_FILE.get(task, 'metrics.json')}")["seconds"])
    except Exception:
        return None


ROOT = Path(__file__).resolve().parent.parent.parent
CSV_FILE = ROOT / "experiments" / "raw_runs.csv"

measure = st.radio("Time to use", ["Spark time (inside the job)", "Whole job time"], horizontal=True)
spark_time = measure.startswith("Spark")

# 1. the runs of this app's platform, read live from the job list
rows = []
try:
    jobs = [j for j in backend.get_jobs() if (j.get("attempt") or "").startswith("speedup-")]
except Exception as e:
    st.warning(f"Could not load the jobs: {e}")
    jobs = []
running = len([j for j in jobs if j["status"] not in ["completed", "failed"]])
if running:
    st.caption(f"{running} speedup run(s) still running on {config.MODE}")
with st.spinner("Reading the run times..."):
    for j in jobs:
        if j["status"] != "completed":
            continue
        sec = spark_seconds(j["run_id"], j["task"]) if spark_time else float(j.get("glue_execution_time") or 0)
        if sec:
            rows.append({"platform": config.MODE, "dataset": j["dataset"], "task": j["task"],
                         "executors": int(j["executors"]), "seconds": sec, "run_id": j["run_id"]})

# 2. the runs saved in experiments/raw_runs.csv (pushed to git), so the local pc runs show here too
if CSV_FILE.exists() and CSV_FILE.stat().st_size > 0:
    saved = pd.read_csv(CSV_FILE)
    if "platform" not in saved.columns:
        saved["platform"] = "databricks"
    if "dataset" not in saved.columns:
        saved["dataset"] = ""
    col = "script_seconds" if spark_time else "glue_execution_time"
    seen = set(r["run_id"] for r in rows)
    for _, r in saved.iterrows():
        sec = pd.to_numeric(r.get(col), errors="coerce")
        if r["run_id"] in seen or pd.isna(sec) or sec <= 0:
            continue
        rows.append({"platform": r["platform"], "dataset": r["dataset"] if isinstance(r["dataset"], str) else "",
                     "task": r["task"], "executors": int(r["executors"]), "seconds": float(sec), "run_id": r["run_id"]})

runs = pd.DataFrame(rows)
if len(runs) == 0:
    st.info("No speedup runs yet. Run for example:  uv run python experiments/run_speedup.py "
            "--dataset raw/big.csv --task kmeans --repeats 3")
    st.stop()
datasets = sorted(set(d for d in runs["dataset"] if d))
if len(datasets) > 1:
    dataset = st.selectbox("Dataset", datasets)
    runs = runs[(runs["dataset"] == dataset) | (runs["dataset"] == "")]
st.write(f"{len(runs)} finished runs: " + ", ".join(f"{n} on {p}" for p, n in runs["platform"].value_counts().items()))
runs["line"] = runs["task"] + " (" + runs["platform"] + ")"

table = runs.groupby(["platform", "task", "line", "executors"], as_index=False).agg(runs=("seconds", "size"), avg_seconds=("seconds", "mean"),
                                                                  min_seconds=("seconds", "min"), max_seconds=("seconds", "max"))
table["speedup"] = None
table["efficiency"] = None
for line in table["line"].unique():
    base = table[(table["line"] == line) & (table["executors"] == 1)]
    if len(base) == 0:
        continue
    t1 = base["avg_seconds"].iloc[0]
    idx = table["line"] == line
    table.loc[idx, "speedup"] = (t1 / table.loc[idx, "avg_seconds"]).round(2)
    table.loc[idx, "efficiency"] = (table.loc[idx, "speedup"] / table.loc[idx, "executors"]).astype(float).round(2)
for c in ["avg_seconds", "min_seconds", "max_seconds"]:
    table[c] = table[c].round(2)

st.subheader("Averages")
st.dataframe(table.drop(columns="line"), hide_index=True, use_container_width=True)
st.download_button("Download the table (csv)", table.drop(columns="line").to_csv(index=False), file_name="speedup_summary.csv")

res = table[table["speedup"].notna()].copy()
if len(res) == 0:
    st.info("The speedup needs runs with 1 executor")
    st.stop()
res["speedup"] = res["speedup"].astype(float)
res["efficiency"] = res["efficiency"].astype(float)
left, right = st.columns(2)
with left:
    fig = px.line(res, x="executors", y="speedup", color="line", markers=True, title="Speedup",
                  labels={"line": "task (platform)"})
    fig.add_scatter(x=[1, 8], y=[1, 8], mode="lines", line={"dash": "dash", "color": "gray"}, name="ideal")
    fig.update_xaxes(tickvals=config.EXECUTORS)
    st.plotly_chart(fig, use_container_width=True)
with right:
    fig = px.line(res, x="executors", y="efficiency", color="line", markers=True, title="Efficiency (1 = perfect)",
                  labels={"line": "task (platform)"})
    fig.update_xaxes(tickvals=config.EXECUTORS)
    st.plotly_chart(fig, use_container_width=True)
st.plotly_chart(px.bar(res, x="executors", y="avg_seconds", color="line", barmode="group", labels={"line": "task (platform)"},
                       title="Average time (seconds)").update_xaxes(type="category"), use_container_width=True)

with st.expander("Every run"):
    st.dataframe(runs.drop(columns="line").sort_values(["platform", "task", "executors"]), hide_index=True, use_container_width=True)
