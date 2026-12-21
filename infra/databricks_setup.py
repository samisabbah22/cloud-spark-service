"""Databricks Free Edition setup (A runs it; safe to run again).

  uv run python infra/databricks_setup.py           everything: check login, make the volume,
                                                     upload the code, write the two settings files
  uv run python infra/databricks_setup.py --code    only upload the code again (after a change in spark_jobs/)
  uv run python infra/databricks_setup.py --test    upload the sample file and run one Profile job
  uv run python infra/databricks_setup.py --settings only write the two settings files again
                                                     (infra/aws_s3_app_user.ps1 runs it to add the S3 keys)

It needs CSS_DBX_HOST and CSS_DBX_TOKEN (it asks for them if they are not set).
"""
import io
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HOME = Path.home()
ENV_FILE = HOME / "cloud-spark-dbx-env.ps1"
SECRETS_FILE = HOME / "cloud-spark-streamlit-secrets.toml"

os.environ["CSS_MODE"] = "databricks"
for name, question in [("CSS_DBX_HOST", "Workspace URL (like https://dbc-xxxx.cloud.databricks.com): "),
                       ("CSS_DBX_TOKEN", "Access token (starts with dapi): ")]:
    if not os.environ.get(name):
        os.environ[name] = input(question).strip()
os.environ["CSS_DBX_HOST"] = os.environ["CSS_DBX_HOST"].rstrip("/")
if not os.environ["CSS_DBX_HOST"].startswith("https://"):
    os.environ["CSS_DBX_HOST"] = "https://" + os.environ["CSS_DBX_HOST"]

sys.path.insert(0, str(ROOT / "app"))
import config  # noqa: E402
import databricks_backend as dbx  # noqa: E402
from databricks.sdk.errors import NotFound  # noqa: E402
from databricks.sdk.service import catalog, workspace  # noqa: E402

w = dbx.w


def ok(text):
    print("OK:", text)


def check_login():
    me = w.current_user.me()
    ok(f"logged in to {config.DBX_HOST} as {me.user_name}")


def make_volume():
    full = f"{config.DBX_CATALOG}.{config.DBX_SCHEMA}.{config.DBX_VOLUME}"
    try:
        w.volumes.read(full)
        ok(f"volume {full} already exists")
    except NotFound:
        w.volumes.create(config.DBX_CATALOG, config.DBX_SCHEMA, config.DBX_VOLUME, catalog.VolumeType.MANAGED,
                         comment="cloud spark service: raw/, outputs/, jobs/")
        ok(f"created volume {full}")
    for folder in ["raw", "outputs", "jobs"]:
        w.files.create_directory(f"{dbx.VOLUME}/{folder}")
    ok(f"folders raw/, outputs/, jobs/ in {dbx.VOLUME}")


def upload_code():
    # databricks runs databricks_entry.py from the workspace, and it imports spark_jobs/ next to it
    code = config.DBX_CODE_DIR
    w.workspace.mkdirs(f"{code}/spark_jobs")
    files = [ROOT / "databricks_entry.py"] + sorted((ROOT / "spark_jobs").glob("*.py"))
    for f in files:
        target = f"{code}/{f.name}" if f.name == "databricks_entry.py" else f"{code}/spark_jobs/{f.name}"
        data = f.read_bytes() or b"\n"  # an empty file is refused
        w.workspace.upload(target, io.BytesIO(data), format=workspace.ImportFormat.AUTO, overwrite=True)
        print("   uploaded", target)
    ok(f"code uploaded to {code}")


def write_settings():
    values = {
        "CSS_MODE": "databricks",
        "CSS_DBX_HOST": config.DBX_HOST,
        "CSS_DBX_TOKEN": config.DBX_TOKEN,
    }
    # files in the S3 bucket (see infra/aws_s3_app_user.ps1, it adds the keys to both files)
    if config.STORAGE == "s3":
        values.update({"CSS_STORAGE": "s3", "CSS_BUCKET": config.BUCKET,
                       "CSS_AWS_ACCESS_KEY_ID": config.AWS_ACCESS_KEY_ID,
                       "CSS_AWS_SECRET_ACCESS_KEY": config.AWS_SECRET_ACCESS_KEY})
    toml = [f'{k} = "{v}"' for k, v in values.items()]
    SECRETS_FILE.write_text("\n".join(toml) + "\n", encoding="utf-8")

    ps = ["# run this before the app or the scripts:  . $HOME\\cloud-spark-dbx-env.ps1"]
    ps += [f"$env:{k} = '{v}'" for k, v in values.items()]
    ENV_FILE.write_text("\r\n".join(ps) + "\r\n", encoding="utf-8")
    ok(f"wrote {SECRETS_FILE} and {ENV_FILE} (they contain the token: never put them in git)")


def test_run():
    import subprocess
    dbx.store_put("raw/sales.csv", (ROOT / "data" / "samples" / "sales.csv").read_bytes())
    where = f"s3://{config.BUCKET}/" if dbx.USE_S3 else dbx.VOLUME + "/"
    ok(f"uploaded {where}raw/sales.csv")
    print("running a Profile job on Databricks (the first one can take 1-3 minutes to start)...")
    result = subprocess.run([sys.executable, str(ROOT / "experiments" / "run_speedup.py"),
                             "--dataset", "raw/sales.csv", "--task", "profile",
                             "--repeats", "1", "--executors", "2", "--no_csv", "yes"])
    if result.returncode != 0:
        sys.exit("the test job failed, the error is above")
    ok("Databricks works. See it in Databricks > Jobs & Pipelines > Runs")


if __name__ == "__main__":
    check_login()
    if "--code" in sys.argv:
        upload_code()
    elif "--test" in sys.argv:
        test_run()
    elif "--settings" in sys.argv:
        write_settings()
    else:
        make_volume()
        upload_code()
        write_settings()
        print("Done. Next: uv run python infra/databricks_setup.py --test")
