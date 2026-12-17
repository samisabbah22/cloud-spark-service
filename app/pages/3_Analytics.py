import streamlit as st

import aws_backend
import config
from helpers import check_login, get_dataset

check_login()
st.header("Analytics")
dataset = get_dataset()

try:
    columns = aws_backend.get_columns(dataset)
except Exception:
    columns = []

if len(columns) == 0:
    st.caption("Could not read the columns (parquet file?), write the names yourself or leave empty")

task = st.selectbox("Task", ["supervised", "kmeans", "fpgrowth", "aggregation"])
executors = st.selectbox("Executors", config.EXECUTORS)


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
if task == "supervised":
    params["--label_col"] = pick_column("Label column")
    params["--feature_cols"] = pick_columns("Feature columns")
    params["--num_trees"] = st.number_input("Number of trees", 5, 100, 30)
    params["--max_depth"] = st.number_input("Max depth", 2, 20, 8)
elif task == "kmeans":
    params["--feature_cols"] = pick_columns("Feature columns")
    params["--k_values"] = st.text_input("K values", "3,4,5,6")
    params["--max_iter"] = st.number_input("Max iterations", 5, 50, 20)
elif task == "fpgrowth":
    params["--invoice_col"] = pick_column("Invoice (basket) column")
    params["--item_col"] = pick_column("Item column")
    params["--min_support"] = st.number_input("Min support", 0.001, 1.0, 0.02, step=0.01, format="%.3f")
    params["--min_confidence"] = st.number_input("Min confidence", 0.01, 1.0, 0.3, step=0.05)
elif task == "aggregation":
    params["--time_col"] = pick_column("Time column")
    params["--value_col"] = pick_column("Value column")

if st.button("Run"):
    run_id = aws_backend.make_run_id(task, executors)
    try:
        aws_backend.start_job(run_id, dataset, task, executors, params)
        st.success("Job started: " + run_id)
    except Exception as e:
        st.error(f"Could not start the job: {e}")
