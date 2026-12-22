import io
from datetime import datetime

import pandas as pd
import streamlit as st

import backend
import config
import views

st.set_page_config(page_title="Cloud Spark Service", layout="wide")

st.title("Cloud Spark Service")
WHERE = {"aws": "AWS Glue", "databricks": "Databricks (serverless Spark)"}
where = WHERE.get(config.MODE, "this computer (local PySpark)")
st.write(f"Upload a dataset, choose the steps and run them all on {where}. Old runs are in the **Results** page.")



def file_info(name, data):
    # basic info about an uploaded file: size, and the first 5 rows read with pandas (only the start of the file)
    info = {"name": name, "size_mb": round(len(data) / 1024 / 1024, 2), "preview": None}
    try:
        lower = name.lower()
        if lower.endswith(".csv"):
            info["preview"] = pd.read_csv(io.BytesIO(data), nrows=5)
        elif lower.endswith(".json"):
            try:
                info["preview"] = pd.read_json(io.BytesIO(data), lines=True, nrows=5)
            except ValueError:
                info["preview"] = pd.read_json(io.BytesIO(data)).head(5)
        elif lower.endswith(".parquet"):
            info["preview"] = pd.read_parquet(io.BytesIO(data)).head(5)
    except Exception:
        pass  # no preview, the Profile task still works
    return info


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
            st.session_state["upload_info"] = file_info(key, uploaded.getvalue())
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

# basic information about the file that was just uploaded (run Profile for the full Spark summary)
info = st.session_state.get("upload_info")
if info and info["name"] == dataset:
    st.subheader("Uploaded file")
    preview = info["preview"]
    a, b, c = st.columns(3)
    a.metric("File size", f"{info['size_mb']} MB")
    n_cols = len(preview.columns) if preview is not None else (len(columns) or "-")
    b.metric("Columns", n_cols)
    c.metric("Format", dataset.rsplit(".", 1)[-1].upper())
    if preview is not None:
        st.write("First 5 rows:")
        st.dataframe(preview, hide_index=True, use_container_width=True)
        st.write("Column types (guessed from the first rows):")
        types = pd.DataFrame({"column": preview.columns, "type": [str(t) for t in preview.dtypes]})
        st.dataframe(types, hide_index=True)
    st.caption("The **Profile** step below gives the row count, missing values, distinct values and min/max/mean computed by Spark.")

# ---------------- 2. choose the steps ----------------
# the pipeline: profile -> prepare (clean) -> the analytics tasks.
# every step runs one time for each number of executors, one job after the other,
# so the times are fair and we can compare 1, 2, 4 and 8 executors.
st.header("2. Choose the steps")
pipeline = st.session_state.get("pipeline")
running = pipeline is not None and not pipeline["done"]


def pick_column(label, key):
    if columns:
        value = st.selectbox(label, ["auto"] + columns, key=key)
        return "" if value == "auto" else value
    return st.text_input(label + " (empty = auto)", key=key)


def pick_columns(label, key):
    if columns:
        return ",".join(st.multiselect(label + " (empty = all numeric columns)", columns, key=key))
    return st.text_input(label + " (comma separated, empty = all numeric)", key=key)


def start_step(pipeline, step):
    # analytics tasks read the cleaned data if a prepare job finished, otherwise the original file
    dataset = pipeline["dataset"]
    if step["task"] not in ["profile", "prepare"] and pipeline["use_clean"]:
        cleaned = [s for s in pipeline["steps"] if s["task"] == "prepare" and s["status"] == "completed"]
        if cleaned:
            dataset = f"{config.OUTPUT_FOLDER}{cleaned[0]['run_id']}/prepared/"
    step["run_id"] = backend.make_run_id(step["task"], step["executors"])
    try:
        backend.start_job(step["run_id"], dataset, step["task"], step["executors"], step["params"], pipeline["attempt"])
        step["status"] = "submitting"
    except Exception as e:
        step["status"] = "failed"
        step["job"] = {"run_id": step["run_id"], "task": step["task"], "status": "failed",
                       "error_message": f"Could not start the job: {e}"}


# the settings are a fragment: ticking a box or choosing a column only reloads this part,
# not the whole page. the whole page reloads only when you click "Run all steps".
@st.fragment
def choose_steps():
    executors = st.multiselect("Executors (every step runs once for each one)", config.EXECUTORS,
                               default=config.EXECUTORS)
    chosen = {}  # task -> params

    a, b = st.columns(2)
    with a:
        if st.checkbox("Profile: info about every column", value=True):
            chosen["profile"] = {}
    with b:
        if st.checkbox("Prepare: clean the data", value=True):
            ops = st.multiselect("Cleaning operations", ["dropna", "dedupe", "filter_invalid"], default=["dropna", "dedupe"])
            chosen["prepare"] = {"--prep_ops": ",".join(ops)}
            use_clean = st.checkbox("Use the cleaned data for the tasks below", value=True)
        else:
            use_clean = False

    st.write("**Analytics tasks** (tick the ones you want and choose the columns)")
    a, b = st.columns(2)
    with a:
        with st.container(border=True):
            if st.checkbox("Classification (random forest vs logistic regression)"):
                p = {}
                p["--label_col"] = pick_column("Label column", "sup_label")
                p["--feature_cols"] = pick_columns("Feature columns", "sup_features")
                c1, c2 = st.columns(2)
                p["--num_trees"] = c1.number_input("Number of trees", 5, 100, 30)
                p["--max_depth"] = c2.number_input("Max depth", 2, 20, 8)
                chosen["supervised"] = p
        with st.container(border=True):
            if st.checkbox("Frequent itemsets (FPGrowth, market basket)"):
                p = {}
                c1, c2 = st.columns(2)
                with c1:
                    p["--invoice_col"] = pick_column("Invoice (basket) column", "fp_invoice")
                    p["--min_support"] = st.number_input("Min support", 0.001, 1.0, 0.02, step=0.01, format="%.3f")
                with c2:
                    p["--item_col"] = pick_column("Item column", "fp_item")
                    p["--min_confidence"] = st.number_input("Min confidence", 0.01, 1.0, 0.3, step=0.05)
                chosen["fpgrowth"] = p
    with b:
        with st.container(border=True):
            if st.checkbox("Clustering (KMeans)"):
                p = {}
                p["--feature_cols"] = pick_columns("Feature columns", "km_features")
                c1, c2 = st.columns(2)
                p["--k_values"] = c1.text_input("K values", "3,4,5,6")
                p["--max_iter"] = c2.number_input("Max iterations", 5, 50, 20)
                chosen["kmeans"] = p
        with st.container(border=True):
            if st.checkbox("Time aggregation (totals by day and hour)"):
                p = {}
                c1, c2 = st.columns(2)
                with c1:
                    p["--time_col"] = pick_column("Time column", "agg_time")
                with c2:
                    p["--value_col"] = pick_column("Value column", "agg_value")
                chosen["aggregation"] = p

    total = len(chosen) * len(executors)
    st.caption(f"{total} jobs, one after the other. Keep this page open: the next job starts when the one before it finishes.")


    if st.button("Run all steps", type="primary", disabled=running):
        if len(chosen) == 0 or len(executors) == 0:
            st.warning("choose at least one step and one number of executors")
        elif "prepare" in chosen and chosen["prepare"]["--prep_ops"] == "":
            st.warning("choose at least one cleaning operation")
        else:
            steps = []
            for task in views.ORDER:
                if task in chosen:
                    for n in sorted(executors):
                        steps.append({"task": task, "executors": n, "params": chosen[task], "status": "waiting"})
            pipeline = {
                "attempt": datetime.now().strftime("%Y%m%d-%H%M%S"),
                "dataset": dataset,
                "use_clean": use_clean,
                "steps": steps,
                "done": False,
            }
            st.session_state["pipeline"] = pipeline
            start_step(pipeline, steps[0])
            st.rerun()


choose_steps()

# ---------------- 3. this run ----------------
if pipeline is None:
    st.stop()
if pipeline["dataset"] != dataset and pipeline["done"]:
    st.info("Your last run was on another dataset, see it in the Results page")
    st.stop()

st.header("3. Results of this run")
st.caption(f"Dataset: {pipeline['dataset']} | run {pipeline['attempt']}")
REFRESH_SECONDS = 10


# while the run is not done, this part checks the jobs every 10 seconds by itself,
# starts the next job when one finishes, and reloads the page so the new results show up
@st.fragment(run_every=REFRESH_SECONDS if running else None)
def follow_run():
    steps = pipeline["steps"]
    if not pipeline["done"]:
        try:
            backend.refresh_jobs()
            jobs = {j["run_id"]: j for j in backend.get_jobs()}
        except Exception as e:
            st.error(f"Could not update the status: {e}")
            return
        changed = False
        for s in steps:
            job = jobs.get(s.get("run_id"))
            if job and (s.get("job") is None or job["status"] != s["status"]):
                s["job"] = job
                s["status"] = job["status"]
                changed = True
        if not any(s["status"] in ["submitting", "queued", "running"] for s in steps):
            waiting = [s for s in steps if s["status"] == "waiting"]
            if waiting:
                start_step(pipeline, waiting[0])
            else:
                pipeline["done"] = True
            changed = True
        if changed:
            st.rerun()

    finished = len([s for s in steps if s["status"] in ["completed", "failed"]])
    now = [s for s in steps if s["status"] in ["submitting", "queued", "running"]]
    if now:
        text = f"{finished} of {len(steps)} jobs done. Now running: {now[0]['task']} with {now[0]['executors']} executors"
    else:
        text = f"{finished} of {len(steps)} jobs done"
    st.progress(finished / len(steps), text=text)


follow_run()
views.show_attempt(pipeline["steps"], "now")
