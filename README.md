# Cloud Spark Service

Cloud and Distributed Systems course project.

## Run locally (no Glue)

The Spark jobs can run on your own PC with PySpark, using local folders (or S3 if you want).
The app uses local mode unless `CSS_MODE=aws` is set. Setup and commands for Windows:
[docs/LOCAL_RUN.md](docs/LOCAL_RUN.md).

```powershell
uv sync
uv run python run_local.py --task profile --input_path data/samples/sales.csv
uv run streamlit run app/Home.py
```
