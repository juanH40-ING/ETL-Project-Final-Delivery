"""Message contract for topic `cali_traffic_incidents_stream` (JSON, UTF-8).

Required keys: event_id, event_timestamp, incident_id + every model feature (see ml/features.py).
The OUTCOME (es_grave, tipo_confirmado*) is never part of a message.
"""
import math
from datetime import datetime

from ml.features import CATEGORICAL_FEATURES, FEATURES, LEAKY_COLUMNS, NULLABLE_FEATURES, NUMERIC_FEATURES

META_FIELDS = ["event_id", "event_timestamp", "incident_id"]
MESSAGE_FIELDS = META_FIELDS + FEATURES


def validate_event(event) -> list[str]:
    """Return a list of problems; an empty list means the message is valid for inference."""
    if not isinstance(event, dict):
        return ["message is not a JSON object"]
    errors = []
    for key in META_FIELDS:
        if not event.get(key):
            errors.append(f"missing {key}")
    if event.get("event_timestamp"):
        try:
            datetime.fromisoformat(str(event["event_timestamp"]))
        except ValueError:
            errors.append("event_timestamp is not ISO-8601")
    leaked = [c for c in LEAKY_COLUMNS if c in event]
    if leaked:
        errors.append(f"message contains outcome columns {leaked}")
    for col in NUMERIC_FEATURES:
        val = event.get(col)
        if val is None:
            if col not in NULLABLE_FEATURES:
                errors.append(f"missing numeric feature {col}")
            continue
        try:
            if math.isnan(float(val)):
                if col not in NULLABLE_FEATURES:
                    errors.append(f"NaN in {col}")
        except (TypeError, ValueError):
            errors.append(f"non-numeric value in {col}: {val!r}")
    for col in CATEGORICAL_FEATURES:
        if event.get(col) in (None, ""):
            errors.append(f"missing categorical feature {col}")
    return errors
