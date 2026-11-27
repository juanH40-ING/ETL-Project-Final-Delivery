"""Kafka producer: replays records of the star schema as a stream.

Source of the messages: fact_siniestros joined to dim_tiempo / dim_ubicacion / dim_vehiculo_reporte /
dim_clima (read-only SQL). Only model INPUT features are selected - es_grave and tipo_confirmado_limpio
are not in the SELECT, so the target cannot leak. Each message gets a UUID `event_id` and a UTC
`event_timestamp`; messages are sent with a short delay to simulate a live feed.

    python -m streaming.producer --limit 200 --delay 0.5 [--random]
"""
import argparse
import json
import logging
import sqlite3
import time
import uuid
from datetime import datetime, timezone

from src.utils.config import DB_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_ACCIDENTS

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

QUERY = """
SELECT f.incident_id, t.anio, t.mes, t.dia_semana, t.es_fin_de_semana, f.hora_hecho, f.numero_vehiculos,
       u.comuna, u.zona, u.via_tipo, u.traffic_density_index,
       v.clase_accidente, v.vehiculos_implicados, v.medio_reporte,
       c.temperature_c, c.precipitation_mm, c.wind_speed_kmh
FROM fact_siniestros f
INNER JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
INNER JOIN dim_ubicacion u ON f.ubicacion_key = u.ubicacion_key
INNER JOIN dim_vehiculo_reporte v ON f.vehiculo_reporte_key = v.vehiculo_reporte_key
INNER JOIN dim_clima c ON f.clima_key = c.clima_key
ORDER BY {order}
LIMIT ?;
"""


def fetch_stream_events(limit: int = 100, randomize: bool = False, db_path=DB_PATH) -> list[dict]:
    conn = sqlite3.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(QUERY.format(order="RANDOM()" if randomize else "f.siniestro_sk DESC"), (limit,)).fetchall()
    finally:
        conn.close()
    events = []
    for r in rows:
        payload = dict(r)
        payload["event_id"] = str(uuid.uuid4())
        payload["event_timestamp"] = datetime.now(timezone.utc).isoformat()
        events.append(payload)
    return events


def run_producer(delay_seconds: float = 0.5, limit: int = 100, randomize: bool = False) -> int:
    from kafka import KafkaProducer  # imported lazily so the module can be tested without a broker

    events = fetch_stream_events(limit=limit, randomize=randomize)
    if not events:
        raise RuntimeError("fact_siniestros is empty: run the ETL pipeline before starting the producer.")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    logger.info(f"Publishing {len(events)} events to topic '{KAFKA_TOPIC_ACCIDENTS}'...")
    try:
        for event in events:
            producer.send(KAFKA_TOPIC_ACCIDENTS, key=event["incident_id"], value=event)
            logger.info(f"Sent event_id={event['event_id']} incident_id={event['incident_id']} "
                        f"comuna={event['comuna']} hour={event['hora_hecho']}")
            time.sleep(delay_seconds)
        producer.flush()
    finally:
        producer.close()
    return len(events)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--limit", type=int, default=100)
    ap.add_argument("--delay", type=float, default=0.5)
    ap.add_argument("--random", action="store_true", help="sample random incidents instead of the latest ones")
    a = ap.parse_args()
    run_producer(delay_seconds=a.delay, limit=a.limit, randomize=a.random)
