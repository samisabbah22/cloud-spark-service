import plotly.express as px
import streamlit as st

import backend
from helpers import check_login

check_login()
st.header("Results")

try:
    jobs = backend.get_jobs()
except Exception as e:
    st.error(f"Could not load the jobs: {e}")
    st.stop()

if len(jobs) == 0:
    st.info("No jobs yet")
    st.stop()

run_id = st.selectbox("Job", [j["run_id"] for j in jobs])
files = backend.list_outputs(run_id)
if len(files) == 0:
    st.warning("No results yet, check the status in the Jobs page")
    st.stop()

for key in files:
    name = key.split("/")[-1]
    link = backend.download_link(key)
    if link:
        st.link_button("Download " + name, link)
    else:
        # local mode: no s3 link, so stream the file from the pc
        st.download_button("Download " + name, backend.read_bytes(key), file_name=name, key=key)
    if not name.endswith(".json"):
        continue

    data = backend.read_json(key)
    task = data.get("task")
    if task == "kmeans":
        chart = {"k": list(data["scores_by_k"].keys()), "silhouette": list(data["scores_by_k"].values())}
        st.plotly_chart(px.bar(chart, x="k", y="silhouette", title="Silhouette score for each k"))
    elif task == "supervised":
        imp = data["feature_importances"]
        chart = {"feature": list(imp.keys()), "importance": list(imp.values())}
        st.plotly_chart(px.bar(chart, x="feature", y="importance", title="Feature importance"))
        st.write("Random forest accuracy:", data["rf_accuracy"], " | Logistic regression accuracy:", data["lr_accuracy"])
    elif task == "aggregation":
        st.dataframe(data["rows"])
    elif task == "fpgrowth":
        st.write("Top rules")
        st.dataframe(data["top_rules"])

    with st.expander(name):
        st.json(data)
