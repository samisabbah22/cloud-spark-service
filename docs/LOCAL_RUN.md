# Run the Spark jobs locally (Windows)

Use this while AWS Glue is not available on the account. The same code in `spark_jobs/`
runs on your PC with PySpark. Nothing in the Glue path changes: `glue_entry.py`,
`infra/build_glue_zip.py` and `app/aws_backend.py` are the same as before.

| | Glue (CSS_MODE=aws) | Local (CSS_MODE=local, the default) |
|---|---|---|
| Spark runs on | Glue workers (G.1X) | your PC, `local[N]` = N threads |
| "Executors" 1/2/4/8 | Glue workers + 1 driver | N CPU threads |
| Files | `s3://<bucket>/raw/`, `outputs/` | `local_data/raw/`, `local_data/outputs/` |
| Job list | DynamoDB `cloud-spark-jobs` | `local_data/jobs/*.json` |
| Cost | per DPU-hour | free |

## 1. One-time setup

Run these in PowerShell.

**Java 17** (Spark 3.5 supports Java 8, 11 and 17):

```powershell
winget install EclipseAdoptium.Temurin.17.JDK
```

Close and reopen PowerShell, then check `java -version` shows 17. If it shows another
version, set `JAVA_HOME` to the Temurin 17 folder:

```powershell
[Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Eclipse Adoptium\jdk-17.0.13.11-hotspot", "User")
```

(use the real folder name from `C:\Program Files\Eclipse Adoptium\`).

**winutils** (Spark needs it on Windows to write files, e.g. the parquet of the prepare task):

```powershell
New-Item -ItemType Directory -Force C:\hadoop\bin | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin"
Invoke-WebRequest "$base/winutils.exe" -OutFile C:\hadoop\bin\winutils.exe
Invoke-WebRequest "$base/hadoop.dll"   -OutFile C:\hadoop\bin\hadoop.dll
[Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
$p = [Environment]::GetEnvironmentVariable("Path", "User")
[Environment]::SetEnvironmentVariable("Path", "$p;C:\hadoop\bin", "User")
```

Close and reopen PowerShell after this. If you still get `UnsatisfiedLinkError ... NativeIO`,
also copy `hadoop.dll` to `C:\Windows\System32` (needs an admin PowerShell).

**Python packages** (PySpark is in the dev group, `uv sync` installs it):

```powershell
cd D:\CloudProject\cloud-spark-service
uv sync
```

## 2. Run one job from the command line

```powershell
uv run python run_local.py --task profile --input_path data/samples/sales.csv
uv run python run_local.py --task prepare --input_path data/samples/sales.csv --prep_ops dropna,dedupe,filter_invalid
uv run python run_local.py --task aggregation --input_path data/samples/sales.csv --executors 4
```

The result JSON is printed and saved in `local_data\outputs\<run_id>\` (`profile.json`,
`prepare_summary.json`, `metrics.json`, and `prepared\` for the cleaned parquet).
`status.json` there says `completed` or `failed` and how many seconds it took.

Options:

- `--executors N` number of local threads (default 2)
- `--run_id` and `--output_path` are optional, a run id and `local_data/outputs/<run_id>/` are made for you
- every other argument goes to the task like on Glue (`--time_col`, `--value_col`, `--prep_ops`, ...)

### Use the S3 bucket instead of local files (optional)

S3 still works on the account, only Glue is blocked. Give `s3://` paths and the script
downloads the input first and uploads the results at the end (it uses your normal `aws configure` login):

```powershell
uv run python run_local.py --task profile `
  --input_path s3://cloud-spark-iugaza-2026/raw/sales.csv `
  --output_path s3://cloud-spark-iugaza-2026/outputs/local-test-1/
```

## 3. Run the Streamlit app locally

```powershell
uv run streamlit run app/Home.py
```

The app is in local mode by default: uploads go to `local_data\raw\`, jobs run with
`run_local.py` in the background, and the Jobs list is kept in `local_data\jobs\`.
A job's console output is in `local_data\outputs\<run_id>\log.txt`.

## 4. Going back to Glue later

When the account is verified, run `glue-create-job.ps1` again and start the app with:

```powershell
$env:CSS_MODE = "aws"
uv run streamlit run app/Home.py
```

On the EC2 server `infra/streamlit.service` already sets `CSS_MODE=aws`.

## Common problems

- `Python worker failed to connect back`: run through `uv run` (the script sets `PYSPARK_PYTHON` for you).
- `JAVA_HOME is not set` or `UnsupportedClassVersionError`: install Java 17 and reopen PowerShell.
- `HADOOP_HOME and hadoop.home.dir are unset` or `NativeIO$Windows.access0`: winutils step above.
- `No module named spark_jobs.supervised` (or `clustering`, `fpgrowth`): that task is not written yet.
