# speedup and efficiency from experiments/raw_runs.csv (made by run_speedup.py)
# every platform (databricks, local) is shown on its own: kmeans (databricks), kmeans (local), ...
# run: uv run python experiments/analysis.py
# or:  uv run python experiments/analysis.py --time-col glue_execution_time   (the whole job time)
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

time_col = "script_seconds"  # the time inside the spark script, without the start-up of the job
if len(sys.argv) == 3 and sys.argv[1] == "--time-col":
    time_col = sys.argv[2]

df = pd.read_csv("experiments/raw_runs.csv")
if len(df) == 0:
    print("raw_runs.csv is empty, add the runs first")
    sys.exit()
if "platform" not in df.columns:
    df["platform"] = "databricks"  # old file, from before we had local runs
df = df[pd.to_numeric(df[time_col], errors="coerce") > 0]
df[time_col] = df[time_col].astype(float)

# average of the repeated runs
avg = df.groupby(["platform", "task", "executors"], as_index=False).agg(runs=(time_col, "size"), avg_seconds=(time_col, "mean"))

results = []
for (platform, task), t in avg.groupby(["platform", "task"]):
    t = t.sort_values("executors")
    if 1 not in t["executors"].values:
        print("no run with 1 executor for", task, "on", platform, "so no speedup")
        continue
    t1 = t[t["executors"] == 1]["avg_seconds"].values[0]
    for _, row in t.iterrows():
        speedup = t1 / row["avg_seconds"]
        results.append({
            "platform": platform,
            "task": task,
            "executors": row["executors"],
            "runs": row["runs"],
            "avg_seconds": round(row["avg_seconds"], 2),
            "speedup": round(speedup, 2),
            "efficiency": round(speedup / row["executors"], 2),
        })

res = pd.DataFrame(results)
if len(res) == 0:
    sys.exit()
print(res.to_string(index=False))
res.to_csv("experiments/summary.csv", index=False)

# speedup chart, one line for each task on each platform
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
for (platform, task), t in res.groupby(["platform", "task"]):
    style = "-" if platform == "databricks" else "--"
    ax1.plot(t["executors"], t["speedup"], style, marker="o", label=f"{task} ({platform})")
    ax2.plot(t["executors"], t["efficiency"], style, marker="o", label=f"{task} ({platform})")
ax1.plot([1, 8], [1, 8], ":", color="gray", label="ideal")
ax1.set_xlabel("executors (databricks: partitions, local: cpu cores)")
ax1.set_ylabel("speedup")
ax1.set_title("Speedup (" + time_col + ")")
ax1.set_xticks([1, 2, 4, 8])
ax1.legend()
ax2.set_xlabel("executors")
ax2.set_ylabel("efficiency (1 = perfect)")
ax2.set_title("Efficiency")
ax2.set_xticks([1, 2, 4, 8])
ax2.legend()
fig.tight_layout()
fig.savefig("experiments/speedup.png")
print("saved experiments/summary.csv and experiments/speedup.png")
