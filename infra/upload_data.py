"""uploads a big dataset to the storage of the current mode (no 200 MB limit like the app)
usage: uv run python infra/upload_data.py D:\\data\\big.csv   -> shows in the app as raw/big.csv
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))

import config  # noqa: E402

if len(sys.argv) != 2:
    print(__doc__ or "usage: python infra/upload_data.py <file>")
    sys.exit(1)

path = sys.argv[1]
key = config.RAW_FOLDER + os.path.basename(path).replace(" ", "_")
size = round(os.path.getsize(path) / 1024 / 1024, 1)
print(f"uploading {path} ({size} MB) to {key} ({config.MODE} mode)...")

if config.MODE == "databricks":
    import databricks_backend
    with open(path, "rb") as f:
        if databricks_backend.USE_S3:
            databricks_backend.s3.upload_fileobj(f, config.BUCKET, key)  # the job copies it to the volume
        else:
            databricks_backend.w.files.upload(databricks_backend.path_of(key), f, overwrite=True)
elif config.MODE == "aws":
    import aws_backend
    aws_backend.s3.upload_file(path, config.BUCKET, key)
else:
    import shutil
    target = ROOT / "local_data" / key
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(path, target)
print("done:", key)
