import streamlit as st

import config


def check_login():
    if config.APP_PASSWORD == "" or st.session_state.get("logged_in"):
        return
    st.subheader("Login")
    password = st.text_input("Password", type="password")
    if st.button("Login"):
        if password == config.APP_PASSWORD:
            st.session_state["logged_in"] = True
            st.rerun()
        else:
            st.error("wrong password")
    st.stop()


def get_dataset():
    if "dataset" not in st.session_state:
        st.warning("Please choose a dataset from the Datasets page first")
        st.stop()
    st.write("Dataset:", st.session_state["dataset"])
    return st.session_state["dataset"]
