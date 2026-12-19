import pandas as pd
import streamlit as st

import backend
from helpers import check_login

check_login()
st.header("Jobs")

if st.button("Refresh Status"):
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
    cols = ["run_id", "task", "executors", "status", "dataset", "submitted_at", "glue_execution_time", "error_message"]
    df = df[[c for c in cols if c in df.columns]]
    st.dataframe(df)
