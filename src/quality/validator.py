"""Data-quality gate built on Great Expectations (>=1.0).

* The expectation suite lives in great_expectations/expectations/cali_traffic_suite.json
  and each expectation carries meta.severity = "critical" | "warning".
* Every run is recorded (JSON file + table `dq_validation_log` in the warehouse).
* If any CRITICAL expectation fails, `DataQualityError` is raised and nothing is loaded.
"""
import json
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.utils.config import DB_PATH, GE_SUITE_PATH, VALIDATION_DIR

logger = logging.getLogger(__name__)

DQ_LOG_DDL = """
CREATE TABLE IF NOT EXISTS dq_validation_log (
    validation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    suite_name TEXT NOT NULL,
    executed_at TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    passed INTEGER NOT NULL CHECK (passed IN (0, 1)),
    critical_failed INTEGER NOT NULL,
    warnings_failed INTEGER NOT NULL,
    result_json TEXT NOT NULL
);
"""


class DataQualityError(Exception):
    """Raised when at least one critical expectation fails."""


def _class_name(expectation_type: str) -> str:
    return "".join(part.capitalize() for part in expectation_type.split("_"))


def load_suite_definition(path: Path = GE_SUITE_PATH) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _build_ge_suite(definition: dict):
    import great_expectations as gx
    import great_expectations.expectations as gxe

    suite = gx.ExpectationSuite(name=definition["expectation_suite_name"])
    for exp in definition["expectations"]:
        cls = getattr(gxe, _class_name(exp["expectation_type"]))
        suite.add_expectation(cls(**exp["kwargs"], meta=exp.get("meta", {})))
    return suite


def _jsonable(value):
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    try:
        return float(value)
    except Exception:
        return str(value)


def run_validation(df: pd.DataFrame, run_id: str = "manual") -> dict:
    """Execute the suite and return a JSON-serialisable report (does not raise)."""
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")   # must exist before expectations are created
    definition = load_suite_definition()
    suite = _build_ge_suite(definition)
    asset = context.data_sources.add_pandas("etl_runtime").add_dataframe_asset("enriched")
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": df})
    ge_result = batch.validate(suite)

    details = []
    for r in ge_result.results:
        cfg = r.expectation_config
        res = r.result or {}
        details.append({
            "expectation": cfg.type,
            "column": cfg.kwargs.get("column"),
            "kwargs": {k: _jsonable(v) if not isinstance(v, (list, dict)) else v for k, v in cfg.kwargs.items() if k != "batch_id"},
            "severity": (cfg.meta or {}).get("severity", "critical"),
            "why": (cfg.meta or {}).get("why", ""),
            "success": bool(r.success),
            "observed_value": _jsonable(res.get("observed_value")),
            "unexpected_count": _jsonable(res.get("unexpected_count")),
            "unexpected_percent": _jsonable(res.get("unexpected_percent")),
        })

    critical_failed = [d for d in details if d["severity"] == "critical" and not d["success"]]
    warnings_failed = [d for d in details if d["severity"] != "critical" and not d["success"]]
    return {
        "run_id": run_id,
        "suite_name": definition["expectation_suite_name"],
        "executed_at": datetime.now(timezone.utc).isoformat(),
        "row_count": int(len(df)),
        "passed": len(critical_failed) == 0,
        "critical_failed": len(critical_failed),
        "warnings_failed": len(warnings_failed),
        "expectations_evaluated": len(details),
        "details": details,
    }


def record_validation(report: dict, db_path: Path = DB_PATH, validation_dir: Path = VALIDATION_DIR) -> Path:
    """Persist the report as JSON and as a row of dq_validation_log."""
    validation_dir.mkdir(parents=True, exist_ok=True)
    safe_run = "".join(c if c.isalnum() or c in "-_." else "_" for c in report["run_id"])
    out = validation_dir / f"dq_{safe_run}.json"
    out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(DQ_LOG_DDL)
        conn.execute(
            "INSERT INTO dq_validation_log (run_id, suite_name, executed_at, row_count, passed, "
            "critical_failed, warnings_failed, result_json) VALUES (?,?,?,?,?,?,?,?)",
            (report["run_id"], report["suite_name"], report["executed_at"], report["row_count"],
             int(report["passed"]), report["critical_failed"], report["warnings_failed"],
             json.dumps(report, default=str)),
        )
        conn.commit()
    finally:
        conn.close()
    return out


def validate_transformed_data(df: pd.DataFrame, run_id: str = "manual", record: bool = True) -> dict:
    """Run the suite, record the outcome and raise DataQualityError on critical failures."""
    report = run_validation(df, run_id=run_id)
    if record:
        record_validation(report)

    if not report["passed"]:
        failed = [f"{d['expectation']}({d['column']})" for d in report["details"]
                  if d["severity"] == "critical" and not d["success"]]
        logger.error(f"Data Quality Gate FAILED on critical checks: {failed}")
        raise DataQualityError(f"Critical data-quality checks failed: {failed}")

    logger.info(
        f"Data Quality Gate PASSED ({report['row_count']} rows, "
        f"{report['warnings_failed']} warning(s))."
    )
    return report
