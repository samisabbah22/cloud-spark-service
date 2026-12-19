import streamlit as st

import backend
import config
from helpers import check_login, get_dataset

check_login()
st.header("Profile and Prepare")
dataset = get_dataset()

executors = st.selectbox("Executors", config.EXECUTORS, index=1)

st.subheader("Profile")
if st.button("Run Profile"):
    run_id = backend.make_run_id("profile", executors)
    try:
        backend.start_job(run_id, dataset, "profile", executors)
        st.success("Job started: " + run_id)
    except Exception as e:
        st.error(f"Could not start the job: {e}")

st.subheader("Prepare")
ops = st.multiselect("Operations", ["dropna", "dedupe", "filter_invalid"], default=["dropna", "dedupe"])
if st.button("Run Prepare"):
    if len(ops) == 0:
        st.warning("choose at least one operation")
    else:
        run_id = backend.make_run_id("prepare", executors)
        try:
            backend.start_job(run_id, dataset, "prepare", executors, {"--prep_ops": ",".join(ops)})
            st.success("Job started: " + run_id)
        except Exception as e:
            st.error(f"Could not start the job: {e}")
