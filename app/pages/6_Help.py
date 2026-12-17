import streamlit as st

from helpers import check_login

check_login()
st.header("Help")
st.markdown("""
1. **Datasets**: upload a CSV, JSON or Parquet file or choose one that is already uploaded.
2. **Prepare**: Profile shows info about the columns, Prepare cleans the data (missing values, duplicates, invalid rows).
   The cleaned data shows in the Datasets page when the job is completed.
3. **Analytics**: choose the task, the columns and the number of executors (1, 2, 4 or 8).
4. **Jobs**: click Refresh Status to see the status of the jobs.
5. **Results**: see the charts and download the result files.

Only 2 jobs can run at the same time.
""")
