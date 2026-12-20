# databricks runs this file (python script task); the spark_jobs folder is uploaded next to it
# by infra/databricks_setup.py, and --code_dir tells python where that folder is
import sys

if "--code_dir" in sys.argv:
    sys.path.insert(0, sys.argv[sys.argv.index("--code_dir") + 1])

from spark_jobs.main import main  # noqa: E402

main()
