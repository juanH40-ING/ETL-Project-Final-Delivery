"""Run the whole batch pipeline without Airflow (same task functions, same order as the DAG)."""
import logging
import sys
from datetime import datetime, timezone

from src.pipeline import tasks

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def run_end_to_end_pipeline(train_ml: bool = True, run_id: str | None = None) -> dict:
    run_id = run_id or "manual_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    logger.info(f"Starting ETL run {run_id}")
    summary = {"run_id": run_id}
    for fn in (tasks.extract_accidents, tasks.extract_infrastructure, tasks.extract_weather,
               tasks.extract_homicides_history, tasks.transform_accidents, tasks.transform_infrastructure,
               tasks.transform_weather, tasks.merge_sources):
        summary[fn.__name__] = fn(run_id)
    summary["dq"] = tasks.validate_data_quality(run_id)
    summary["load"] = tasks.load_star_schema(run_id)
    if train_ml:
        summary["ml_metrics"] = tasks.train_model(run_id)
    logger.info("Pipeline completed successfully.")
    return summary


if __name__ == "__main__":
    run_end_to_end_pipeline(train_ml="--no-train" not in sys.argv)
