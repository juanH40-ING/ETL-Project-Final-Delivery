"""Central configuration. Every path can be overridden with an environment variable
(useful for tests, Docker and Airflow workers)."""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

DATA_DIR = Path(os.getenv("ETL_DATA_DIR", BASE_DIR / "data"))
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_PROCESSED_DIR = DATA_DIR / "processed"
STAGING_DIR = DATA_DIR / "airflow_staging"          # intermediate files passed between DAG tasks
VALIDATION_DIR = DATA_DIR / "validation_results"    # JSON copy of every data-quality run

DB_PATH = Path(os.getenv("ETL_DB_PATH", BASE_DIR / "database" / "cali_mobility_dw.db"))
DB_URI = f"sqlite:///{DB_PATH}"
SCHEMA_PATH = BASE_DIR / "database" / "schema.sql"

GE_SUITE_PATH = BASE_DIR / "great_expectations" / "expectations" / "cali_traffic_suite.json"

MODEL_PATH = Path(os.getenv("ETL_MODEL_PATH", BASE_DIR / "ml" / "models" / "accident_severity_pipeline.pkl"))
REPORT_OUTPUT_DIR = Path(os.getenv("ETL_REPORT_DIR", BASE_DIR / "reports" / "static_output"))

# --- Kafka -------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_ACCIDENTS = os.getenv("KAFKA_TOPIC_ACCIDENTS", "cali_traffic_incidents_stream")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "cali-severity-scoring")

# Alert tiers applied to the predicted probability of a severe crash
ALERT_HIGH_THRESHOLD = 0.65
ALERT_MEDIUM_THRESHOLD = 0.40

# --- Public API (Open-Meteo, Cali, Colombia) ----------------------------------------
CALI_LAT = 3.4516
CALI_LON = -76.5320
OPEN_METEO_API_URL = "https://api.open-meteo.com/v1/forecast"
