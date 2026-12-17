import streamlit as st

import aws_backend
from helpers import check_login

check_login()
st.header("Datasets")

uploaded = st.file_uploader("Upload a file", type=["csv", "json", "parquet"])
# streamlit runs the page again after every click so we upload the same file only one time
if uploaded is not None and st.session_state.get("last_upload") != uploaded.file_id:
    try:
        key = aws_backend.upload_file(uploaded.name, uploaded.getvalue())
        st.session_state["last_upload"] = uploaded.file_id
        st.session_state["dataset"] = key
        st.success("Uploaded to " + key)
    except Exception as e:
        st.error(f"Upload failed: {e}")

try:
    files = aws_backend.list_files() + aws_backend.list_prepared()
except Exception as e:
    st.error(f"Could not load the files: {e}")
    st.stop()

if len(files) == 0:
    st.info("No datasets yet, upload one")
    st.stop()

keys = [f["key"] for f in files]
labels = {f["key"]: f["label"] for f in files}
index = 0
if st.session_state.get("dataset") in keys:
    index = keys.index(st.session_state["dataset"])

selected = st.selectbox("Choose dataset", keys, index=index, format_func=lambda k: labels[k])
st.session_state["dataset"] = selected
