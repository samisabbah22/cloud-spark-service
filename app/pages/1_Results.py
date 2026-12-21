import streamlit as st

import backend
import views

st.set_page_config(page_title="Results - Cloud Spark Service", layout="wide")
st.title("Results of old runs")

ACTIVE = ["submitting", "queued", "running"]
REFRESH_SECONDS = 10

try:
    jobs = backend.get_jobs()
except Exception as e:
    st.error(f"Could not load the jobs: {e}")
    st.stop()


# while a job is queued or running, check its status every 10 seconds by itself and reload the page
# when it finishes, so the results show up without clicking anything
@st.fragment(run_every=REFRESH_SECONDS)
def watch_jobs():
    try:
        backend.refresh_jobs()
        still_running = [j for j in backend.get_jobs() if j["status"] in ACTIVE]
    except Exception as e:
        st.error(f"Could not update the status: {e}")
        return
    if len(still_running) == 0:
        st.rerun()
    st.caption(f"{len(still_running)} job(s) still running, this page updates by itself every {REFRESH_SECONDS} seconds.")


if any(j["status"] in ACTIVE for j in jobs):
    watch_jobs()

if len(jobs) == 0:
    st.info("No jobs yet, run some from the Home page")
    st.stop()

# group the jobs by run (all the jobs started by one click on "Run all steps").
# jobs from before we had runs are shown one by one.
runs = {}
for j in jobs:
    runs.setdefault(j.get("attempt") or j["run_id"], []).append(j)


def label(run):
    run_jobs = runs[run]
    tasks = [t for t in views.ORDER if any(j["task"] == t for j in run_jobs)]
    done = len([j for j in run_jobs if j["status"] == "completed"])
    raw = [j["dataset"] for j in run_jobs if "/prepared/" not in j["dataset"]] or [run_jobs[0]["dataset"]]
    dataset = raw[0].rstrip("/").split("/")[-1]
    return f"{run} | {dataset} | {', '.join(tasks)} | {done}/{len(run_jobs)} jobs done"


names = sorted(runs.keys(), key=lambda r: runs[r][-1]["submitted_at"], reverse=True)
run = st.selectbox("Run", names, format_func=label)
run_jobs = runs[run]
st.caption("Datasets: " + ", ".join(sorted(set(j["dataset"] for j in run_jobs))))

steps = [{"task": j["task"], "executors": int(j["executors"]), "status": j["status"], "job": j} for j in run_jobs]
views.show_attempt(steps, "old")
