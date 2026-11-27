"""Single source of truth for the model's input contract.
Used by training, the Kafka producer/consumer and the dashboard."""

NUMERIC_FEATURES = [
    "anio", "mes", "dia_semana", "es_fin_de_semana", "hora_hecho", "numero_vehiculos",
    "traffic_density_index", "temperature_c", "precipitation_mm", "wind_speed_kmh",
]
# These columns are used in the model and must be present in the training data, but they are not used as features. They are used to join the fact table with the dimension tables.
CATEGORICAL_FEATURES = [
    "clase_accidente", "vehiculos_implicados", "medio_reporte", "comuna", "zona", "via_tipo",
]
FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES
TARGET_COLUMN = "es_grave"

# Columns that describe the OUTCOME and must never reach the model or a Kafka message.
LEAKY_COLUMNS = ["es_grave", "tipo_confirmado", "tipo_confirmado_limpio"]

# Only numero_vehiculos may legitimately be missing (the model imputes it).
NULLABLE_FEATURES = ["numero_vehiculos"]
