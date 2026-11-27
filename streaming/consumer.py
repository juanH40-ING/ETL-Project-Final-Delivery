"""Kafka consumer + real-time scoring engine.

* Loads the serialized sklearn Pipeline (preprocessing + model) ONCE.
* For every message: validates the contract -> predicts -> assigns an alert tier -> stores the result
  in `fact_predicciones_streaming` (INSERT OR IGNORE on event_id, so replays do not duplicate rows).
* Invalid messages are counted/logged and never scored.

Two ways to use it:
    python -m streaming.consumer              # stand-alone CLI consumer
    ScoringConsumer(...).start_background()   # used by dashboard/app.py (same code path)
"""
import argparse
import json
import logging
import sqlite3
import threading
from collections import deque
from datetime import datetime, timezone

import joblib
import pandas as pd

from ml.features import FEATURES, NUMERIC_FEATURES
from src.utils.config import (
    ALERT_HIGH_THRESHOLD, ALERT_MEDIUM_THRESHOLD, DB_PATH, KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP, KAFKA_TOPIC_ACCIDENTS, MODEL_PATH,
)
from streaming.schema import validate_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

INSERT_SQL = """
INSERT OR IGNORE INTO fact_predicciones_streaming
(event_id, incident_id, event_timestamp, clase_accidente, vehiculos_implicados, comuna, hora_hecho,
 precipitation_mm, traffic_density_index, prediccion_es_grave, probabilidad_grave, nivel_alerta)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
"""


def alert_level(prob: float) -> str:
    return "HIGH" if prob >= ALERT_HIGH_THRESHOLD else ("MEDIUM" if prob >= ALERT_MEDIUM_THRESHOLD else "LOW")


def load_model(path=MODEL_PATH):
    return joblib.load(path)


def score_event(model, event: dict) -> dict:
    """Run the fitted pipeline on ONE already-validated event."""
    row = pd.DataFrame([{c: event.get(c) for c in FEATURES}])
    for c in NUMERIC_FEATURES:
        row[c] = pd.to_numeric(row[c], errors="coerce")   # None -> NaN (imputed inside the pipeline)
    prob = float(model.predict_proba(row)[0, 1])
    return {
        "event_id": event["event_id"],
        "incident_id": event["incident_id"],
        "event_timestamp": event["event_timestamp"],
        "clase_accidente": event["clase_accidente"],
        "vehiculos_implicados": event["vehiculos_implicados"],
        "comuna": event["comuna"],
        "hora_hecho": int(event["hora_hecho"]),
        "precipitation_mm": float(event["precipitation_mm"]),
        "traffic_density_index": float(event["traffic_density_index"]),
        "predicted_is_severe": int(model.predict(row)[0]),
        "severe_probability": round(prob, 4),
        "alert_level": alert_level(prob),
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }


def persist_prediction(conn: sqlite3.Connection, rec: dict) -> bool:
    cur = conn.execute(INSERT_SQL, (
        rec["event_id"], rec["incident_id"], rec["event_timestamp"], rec["clase_accidente"],
        rec["vehiculos_implicados"], rec["comuna"], rec["hora_hecho"], rec["precipitation_mm"],
        rec["traffic_density_index"], rec["predicted_is_severe"], rec["severe_probability"], rec["alert_level"],
    ))
    conn.commit()
    return cur.rowcount == 1


def process_message(model, raw_value, conn: sqlite3.Connection | None = None) -> tuple[dict | None, list[str]]:
    """Decode -> validate -> score -> persist. Returns (record, errors)."""
    try:
        event = raw_value if isinstance(raw_value, dict) else json.loads(raw_value.decode("utf-8"))
    except Exception as exc:
        return None, [f"undecodable message: {exc}"]
    errors = validate_event(event)
    if errors:
        return None, errors
    rec = score_event(model, event)
    if conn is not None:
        persist_prediction(conn, rec)
    return rec, []


class ScoringConsumer:
    """Thread-safe wrapper that keeps the latest predictions in memory (for the dashboard)."""

    def __init__(self, topic=KAFKA_TOPIC_ACCIDENTS, bootstrap=KAFKA_BOOTSTRAP_SERVERS, group_id=KAFKA_CONSUMER_GROUP,
                 from_beginning=False, persist=True, db_path=DB_PATH, model_path=MODEL_PATH, max_records=500):
        self.topic, self.bootstrap, self.group_id = topic, bootstrap, group_id
        self.from_beginning, self.persist, self.db_path = from_beginning, persist, db_path
        self.model = load_model(model_path)
        self.records = deque(maxlen=max_records)
        self.invalid = deque(maxlen=50)
        self.counters = {"consumed": 0, "scored": 0, "invalid": 0}
        self.connected = False
        self.last_error = None
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None

    def snapshot(self) -> dict:
        with self._lock:
            return {"records": list(self.records), "invalid": list(self.invalid),
                    "counters": dict(self.counters), "connected": self.connected, "last_error": self.last_error}

    def clear(self):
        with self._lock:
            self.records.clear(); self.invalid.clear()
            self.counters.update(consumed=0, scored=0, invalid=0)

    def run(self, max_messages: int | None = None):
        from kafka import KafkaConsumer

        conn = sqlite3.connect(self.db_path, check_same_thread=False) if self.persist else None
        try:
            consumer = KafkaConsumer(
                self.topic, bootstrap_servers=self.bootstrap, group_id=self.group_id,
                auto_offset_reset="earliest" if self.from_beginning else "latest",
                enable_auto_commit=True, consumer_timeout_ms=1000,
            )
            self.connected, self.last_error = True, None
            logger.info(f"Consuming topic '{self.topic}' (group '{self.group_id}')")
            seen = 0
            while not self._stop.is_set():
                for msg in consumer:
                    rec, errors = process_message(self.model, msg.value, conn)
                    with self._lock:
                        self.counters["consumed"] += 1
                        if rec:
                            self.counters["scored"] += 1
                            self.records.append(rec)
                        else:
                            self.counters["invalid"] += 1
                            self.invalid.append({"offset": msg.offset, "errors": errors})
                    if rec:
                        logger.info(f"event={rec['event_id'][:8]} p_severe={rec['severe_probability']:.3f} {rec['alert_level']}")
                    else:
                        logger.warning(f"Skipped invalid message at offset {msg.offset}: {errors}")
                    seen += 1
                    if (max_messages and seen >= max_messages) or self._stop.is_set():
                        break
                if max_messages and seen >= max_messages:
                    break
            consumer.close()
        except Exception as exc:   # broker down, topic missing, ...
            self.connected, self.last_error = False, str(exc)
            logger.error(f"Consumer stopped: {exc}")
        finally:
            if conn:
                conn.close()

    def start_background(self):
        self._thread = threading.Thread(target=self.run, daemon=True, name="kafka-scoring-consumer")
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from-beginning", action="store_true", help="read the topic from the earliest offset")
    ap.add_argument("--max-messages", type=int, default=None)
    a = ap.parse_args()
    ScoringConsumer(from_beginning=a.from_beginning).run(max_messages=a.max_messages)
