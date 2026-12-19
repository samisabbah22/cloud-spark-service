import streamlit as st

import config
from helpers import check_login

st.set_page_config(page_title="Cloud Spark Service", layout="wide")
check_login()

st.title("Cloud Spark Service")
where = "AWS Glue" if config.MODE == "aws" else "this computer (local PySpark)"
st.write(f"Upload a dataset, clean it and run spark jobs on {where}. Use the menu on the left.")

if "dataset" in st.session_state:
    st.info("Selected dataset: " + st.session_state["dataset"])
