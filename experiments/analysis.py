# speedup and efficiency from the runs we did on glue
# run: uv run python experiments/analysis.py
# or:  uv run python experiments/analysis.py --time-col glue_execution_time
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

time_col = "script_seconds"
if len(sys.argv) == 3 and sys.argv[1] == "--time-col":
    time_col = sys.argv[2]

df = pd.read_csv("experiments/raw_runs.csv")
if len(df) == 0:
    print("raw_runs.csv is empty, add the runs first")
    sys.exit()

# average of the repeated runs
avg = df.groupby(["task", "executors"], as_index=False)[time_col].mean()

results = []
for task in avg["task"].unique():
    t = avg[avg["task"] == task].sort_values("executors")
    if 1 not in t["executors"].values:
        print("no run with 1 executor for", task, "so no speedup")
        continue
    t1 = t[t["executors"] == 1][time_col].values[0]
    for _, row in t.iterrows():
        speedup = t1 / row[time_col]
        results.append({
            "task": task,
            "executors": row["executors"],
            "avg_seconds": round(row[time_col], 2),
            "speedup": round(speedup, 2),
            "efficiency": round(speedup / row["executors"], 2),
        })

res = pd.DataFrame(results)
if len(res) == 0:
    sys.exit()
print(res.to_string(index=False))
res.to_csv("experiments/summary.csv", index=False)

# speedup chart
for task in res["task"].unique():
    t = res[res["task"] == task]
    plt.plot(t["executors"], t["speedup"], marker="o", label=task)
plt.plot([1, 8], [1, 8], "--", color="gray", label="ideal")
plt.xlabel("executors")
plt.ylabel("speedup")
plt.title("Speedup (" + time_col + ")")
plt.legend()
plt.savefig("experiments/speedup.png")
print("saved experiments/summary.csv and experiments/speedup.png")
