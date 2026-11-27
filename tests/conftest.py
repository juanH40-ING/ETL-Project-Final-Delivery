import os
import sys
import tempfile
from pathlib import Path

# Isolate every test run: temp data dir, temp warehouse, temp model (set BEFORE importing src.*)
_tmp = Path(tempfile.mkdtemp(prefix="etl_tests_"))
os.environ["ETL_DATA_DIR"] = str(_tmp / "data")
os.environ["ETL_DB_PATH"] = str(_tmp / "dw.db")
os.environ["ETL_MODEL_PATH"] = str(_tmp / "model" / "pipeline.pkl")
os.environ["ETL_REPORT_DIR"] = str(_tmp / "report")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
