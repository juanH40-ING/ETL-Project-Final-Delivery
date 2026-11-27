"""Task functions shared by the Airflow DAG and the plain-Python runner.

Each task reads/writes intermediate files under data/airflow_staging/<run_id>/ and returns only
small values (paths, counts), so it is safe to pass through Airflow XCom and each task can be
retried independently.
"""
import json
import logging
import re
from pathlib import Path

import pandas as pd

from src.etl import extract, load, transform
from src.quality.validator import DataQualityError, validate_transformed_data
from src.utils.config import STAGING_DIR

logger = logging.getLogger(__name__)


def stage_dir(run_id: str) -> Path:
    d = STAGING_DIR / re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    d.mkdir(parents=True, exist_ok=True)
    return d


def _save(df: pd.DataFrame, run_id: str, name: str) -> str:
    path = stage_dir(run_id) / f"{name}.pkl"   # pickle: raw CSVs have mixed-type columns that parquet rejects
    df.to_pickle(path)
    return str(path)


def _load(run_id: str, name: str) -> pd.DataFrame:
    return pd.read_pickle(stage_dir(run_id) / f"{name}.pkl")


# ---- extraction -----------------------------------------------------------------------
def extract_accidents(run_id: str) -> int:
    df = extract.extract_source_1_accidents()
    _save(df, run_id, "s1_raw")
    return int(len(df))


def extract_infrastructure(run_id: str) -> int:
    df = extract.extract_source_2_infrastructure()
    _save(df, run_id, "s2_raw")
    return int(len(df))


def extract_homicides_history(run_id: str) -> int:
    df = extract.extract_source_2_homicides_history()
    if df is None:
        df = pd.DataFrame()
    _save(df, run_id, "s2_history_raw")
    return int(len(df))


def extract_weather(run_id: str) -> int:
    df = extract.extract_source_3_weather_api()
    _save(df, run_id, "s3_raw")
    return int(len(df))


# ---- transformation (one per source) --------------------------------------------------
def transform_accidents(run_id: str) -> int:
    df = transform.transform_accidents(_load(run_id, "s1_raw"))
    _save(df, run_id, "s1_clean")
    return int(len(df))


def transform_infrastructure(run_id: str) -> int:
    df = transform.transform_infrastructure(_load(run_id, "s2_raw"))
    _save(df, run_id, "s2_clean")
    return int(len(df))


def transform_weather(run_id: str) -> int:
    df = transform.transform_weather(_load(run_id, "s3_raw"))
    _save(df, run_id, "s3_clean")
    return int(len(df))


# ---- integration / validation / load ---------------------------------------------------
def merge_sources(run_id: str) -> int:
    merged = transform.merge_sources(
        _load(run_id, "s1_clean"), _load(run_id, "s2_clean"), _load(run_id, "s3_clean")
    )
    _save(merged, run_id, "enriched")
    return int(len(merged))


def validate_data_quality(run_id: str) -> dict:
    """Great Expectations gate. Raises DataQualityError (task FAILED) on critical failures and
    leaves a marker file that the load task requires."""
    df = _load(run_id, "enriched")
    marker = stage_dir(run_id) / "dq_gate.json"
    if marker.exists():
        marker.unlink()
    report = validate_transformed_data(df, run_id=run_id)  # raises on critical failure
    marker.write_text(json.dumps({"passed": True, "rows": report["row_count"]}), encoding="utf-8")
    return {"passed": True, "rows": report["row_count"], "warnings": report["warnings_failed"]}


def load_star_schema(run_id: str) -> dict:
    marker = stage_dir(run_id) / "dq_gate.json"
    if not marker.exists():
        raise DataQualityError("Refusing to load: the data-quality gate did not pass for this run.")
    df = _load(run_id, "enriched")
    hist = _load(run_id, "s2_history_raw")
    raw_rows = len(_load(run_id, "s1_raw"))
    return load.load_to_warehouse(
        df, df_homicides_hist=hist if not hist.empty else None, run_id=run_id, raw_rows=raw_rows, dq_passed=True
    )


def train_model(run_id: str) -> dict:
    from ml.train_model import train_and_save_model
    return train_and_save_model()


def publish_to_kafka(run_id: str, limit: int = 200, delay_seconds: float = 0.2) -> int:
    from streaming.producer import run_producer
    return run_producer(delay_seconds=delay_seconds, limit=limit)
