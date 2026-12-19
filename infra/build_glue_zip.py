# makes dist/spark_jobs.zip for glue
# run it from the repo folder: uv run python infra/build_glue_zip.py
import os
import zipfile

os.makedirs("dist", exist_ok=True)
with zipfile.ZipFile("dist/spark_jobs.zip", "w") as z:
    for f in sorted(os.listdir("spark_jobs")):
        if f.endswith(".py"):
            z.write("spark_jobs/" + f, "spark_jobs/" + f)
            print("added", f)
print("done: dist/spark_jobs.zip")
