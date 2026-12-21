import pandas as pd
import streamlit as st

import backend
import config

st.set_page_config(page_title="Cloud Spark Service", layout="wide")

st.title("Cloud Spark Service")
WHERE = {"aws": "AWS Glue", "databricks": "Databricks (serverless Spark)"}
where = WHERE.get(config.MODE, "this computer (local PySpark)")
st.write(f"Upload a dataset, choose a task and run it on {where}. The charts are in the **Results** page.")

# ---------------- 1. dataset ----------------
st.header("1. Dataset")
left, right = st.columns(2)

with left:
    uploaded = st.file_uploader("Upload a CSV, JSON or Parquet file", type=["csv", "json", "parquet"])
    # streamlit runs the page again after every click so we upload the same file only one time
    if uploaded is not None and st.session_state.get("last_upload") != uploaded.file_id:
        try:
            key = backend.upload_file(uploaded.name, uploaded.getvalue())
            st.session_state["last_upload"] = uploaded.file_id
            st.session_state["dataset"] = key
            st.success("Uploaded to " + key)
        except Exception as e:
            st.error(f"Upload failed: {e}")

try:
    files = backend.list_files() + backend.list_prepared()
except Exception as e:
    st.error(f"Could not load the files: {e}")
    st.stop()

with right:
    if len(files) == 0:
        st.info("No datasets yet, upload one")
        st.stop()
    keys = [f["key"] for f in files]
    labels = {f["key"]: f["label"] for f in files}
    index = 0
    if st.session_state.get("dataset") in keys:
        index = keys.index(st.session_state["dataset"])
    dataset = st.selectbox("Or choose one that is already uploaded", keys, index=index, format_func=lambda k: labels[k])
    st.session_state["dataset"] = dataset

    try:
        columns = backend.get_columns(dataset)
    except Exception:
        columns = []
    if columns:
        st.caption(f"{len(columns)} columns: " + ", ".join(columns))
    else:
        st.caption("Could not read the columns (parquet file?), write the names yourself or leave them on auto")

# ---------------- 2. run a job ----------------
st.header("2. Run a job")
TASKS = {
    "profile": "Profile - info about every column (type, missing, distinct, min/max)",
    "prepare": "Prepare - clean the data (missing values, duplicates, invalid rows)",
    "supervised": "Classification - random forest vs logistic regression",
    "kmeans": "Clustering - KMeans with different k",
    "fpgrowth": "Frequent itemsets - FPGrowth (market basket)",
    "aggregation": "Time aggregation - totals by day of week and hour",
}
c1, c2 = st.columns([3, 1])
task = c1.selectbox("Task", list(TASKS.keys()), format_func=lambda t: TASKS[t])
executors = c2.selectbox("Executors", config.EXECUTORS, index=1)


def pick_column(label):
    if columns:
        value = st.selectbox(label, ["auto"] + columns)
        return "" if value == "auto" else value
    return st.text_input(label + " (empty = auto)")


def pick_columns(label):
    if columns:
        return ",".join(st.multiselect(label + " (empty = all numeric columns)", columns))
    return st.text_input(label + " (comma separated, empty = all numeric)")


params = {}
if task == "prepare":
    ops = st.multiselect("Operations", ["dropna", "dedupe", "filter_invalid"], default=["dropna", "dedupe"])
    params["--prep_ops"] = ",".join(ops)
elif task == "supervised":
    params["--label_col"] = pick_column("Label column")
    params["--feature_cols"] = pick_columns("Feature columns")
    a, b = st.columns(2)
    params["--num_trees"] = a.number_input("Number of trees", 5, 100, 30)
    params["--max_depth"] = b.number_input("Max depth", 2, 20, 8)
elif task == "kmeans":
    params["--feature_cols"] = pick_columns("Feature columns")
    a, b = st.columns(2)
    params["--k_values"] = a.text_input("K values", "3,4,5,6")
    params["--max_iter"] = b.number_input("Max iterations", 5, 50, 20)
elif task == "fpgrowth":
    a, b = st.columns(2)
    with a:
        params["--invoice_col"] = pick_column("Invoice (basket) column")
        params["--min_support"] = st.number_input("Min support", 0.001, 1.0, 0.02, step=0.01, format="%.3f")
    with b:
        params["--item_col"] = pick_column("Item column")
        params["--min_confidence"] = st.number_input("Min confidence", 0.01, 1.0, 0.3, step=0.05)
elif task == "aggregation":
    a, b = st.columns(2)
    with a:
        params["--time_col"] = pick_column("Time column")
    with b:
        params["--value_col"] = pick_column("Value column")

if st.button("Run job", type="primary"):
    if task == "prepare" and params["--prep_ops"] == "":
        st.warning("choose at least one operation")
    else:
        run_id = backend.make_run_id(task, executors)
        try:
            backend.start_job(run_id, dataset, task, executors, params)
            st.success("Job started: " + run_id + " (check the status below)")
        except Exception as e:
            st.error(f"Could not start the job: {e}")

st.caption(f"Only {config.MAX_RUNNING_JOBS} jobs can run at the same time. "
           "Run the same task with 1, 2, 4 and 8 executors to compare the time in the Results page.")

# ---------------- 3. jobs ----------------
st.header("3. Jobs")
if st.button("Refresh status"):
    try:
        backend.refresh_jobs()
    except Exception as e:
        st.error(f"Refresh failed: {e}")

try:
    jobs = backend.get_jobs()
except Exception as e:
    st.error(f"Could not load the jobs: {e}")
    st.stop()

if len(jobs) == 0:
    st.info("No jobs yet")
else:
    df = pd.DataFrame(jobs)
    a, b, c, d = st.columns(4)
    a.metric("All jobs", len(df))
    b.metric("Running", int(df["status"].isin(["queued", "running"]).sum()))
    c.metric("Completed", int((df["status"] == "completed").sum()))
    d.metric("Failed", int((df["status"] == "failed").sum()))

    df = df.rename(columns={"glue_execution_time": "seconds"})
    cols = ["run_id", "task", "executors", "status", "seconds", "dataset", "submitted_at", "error_message"]
    st.dataframe(df[[c for c in cols if c in df.columns]], hide_index=True, use_container_width=True)
