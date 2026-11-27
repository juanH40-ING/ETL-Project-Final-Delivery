import json
import logging
import sqlite3
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import (accuracy_score, average_precision_score, confusion_matrix, f1_score,
                             precision_score, recall_score, roc_auc_score)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from ml.features import CATEGORICAL_FEATURES, FEATURES, NUMERIC_FEATURES, TARGET_COLUMN  # noqa: F401
from src.utils.config import DB_PATH, MODEL_PATH

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Feature contract lives in ml/features.py (shared with Kafka producer/consumer/dashboard)


def load_training_dataframe(db_path: Path = DB_PATH) -> pd.DataFrame:
    query = """
    SELECT
        f.incident_id,
        t.anio,
        t.mes,
        t.dia_semana,
        t.es_fin_de_semana,
        f.hora_hecho,
        f.numero_vehiculos,
        u.comuna,
        u.zona,
        u.via_tipo,
        u.traffic_density_index,
        v.clase_accidente,
        v.vehiculos_implicados,
        v.medio_reporte,
        c.temperature_c,
        c.precipitation_mm,
        c.wind_speed_kmh,
        f.es_grave
    FROM fact_siniestros f
    INNER JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
    INNER JOIN dim_ubicacion u ON f.ubicacion_key = u.ubicacion_key
    INNER JOIN dim_vehiculo_reporte v ON f.vehiculo_reporte_key = v.vehiculo_reporte_key
    INNER JOIN dim_clima c ON f.clima_key = c.clima_key
    WHERE f.es_grave IN (0, 1);
    """
    conn = sqlite3.connect(db_path)
    try:
        df = pd.read_sql(query, conn)
    finally:
        conn.close()
    return df


def build_pipeline() -> Pipeline:
    numeric_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),
    ])

    categorical_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("onehot", OneHotEncoder(handle_unknown="ignore")),
    ])

    preprocessor = ColumnTransformer(
        transformers=[
            ("num", numeric_transformer, NUMERIC_FEATURES),
            ("cat", categorical_transformer, CATEGORICAL_FEATURES),
        ],
        remainder="drop",
    )

    classifier = RandomForestClassifier(
        n_estimators=120,
        max_depth=14,
        min_samples_leaf=10,
        class_weight="balanced",
        random_state=42,
        n_jobs=-1,
    )

    return Pipeline(steps=[
        ("preprocessor", preprocessor),
        ("classifier", classifier),
    ])


def _metrics(y_true, y_pred, y_prob) -> dict:
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
    return {
        "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
        "precision": round(float(precision_score(y_true, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_true, y_pred, zero_division=0)), 4),
        "f1_score": round(float(f1_score(y_true, y_pred, zero_division=0)), 4),
        "roc_auc": round(float(roc_auc_score(y_true, y_prob)), 4),
        "pr_auc": round(float(average_precision_score(y_true, y_prob)), 4),
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "positive_rate_test": round(float(np.mean(y_true)), 4),
    }


def train_and_save_model(
    db_path: Path = DB_PATH,
    model_path: Path = MODEL_PATH,
    sample_limit: int | None = 120000,
) -> dict:
    """Train on the validated star schema and serialize the FULL fitted pipeline (preprocessing + model).

    Evaluation: (1) stratified random 80/20 hold-out and (2) a temporal hold-out (train on all years
    but the latest, test on the latest year) which is closer to real deployment. The preprocessing is
    fitted on the training split only, so no information leaks from the test set.
    """
    df = load_training_dataframe(db_path)
    if df.empty:
        raise ValueError("No training records found in fact_siniestros.")
    if sample_limit and len(df) > sample_limit:
        df = df.sample(n=sample_limit, random_state=42)

    X = df[FEATURES].copy()
    y = df[TARGET_COLUMN].astype(int)
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

    pipeline = build_pipeline()
    logger.info("Training RandomForestClassifier severity pipeline...")
    pipeline.fit(X_train, y_train)
    metrics = {
        "rows_used": int(len(df)),
        "split": "stratified random 80/20",
        **_metrics(y_test, pipeline.predict(X_test), pipeline.predict_proba(X_test)[:, 1]),
    }

    years = sorted(df["anio"].unique())
    if len(years) >= 2:
        last = years[-1]
        tr, te = df[df["anio"] < last], df[df["anio"] == last]
        if te[TARGET_COLUMN].nunique() == 2 and tr[TARGET_COLUMN].nunique() == 2:
            temporal = build_pipeline().fit(tr[FEATURES], tr[TARGET_COLUMN].astype(int))
            metrics["temporal_holdout"] = {
                "train_years": f"{years[0]}-{years[-2]}", "test_year": int(last), "test_rows": int(len(te)),
                **_metrics(te[TARGET_COLUMN].astype(int), temporal.predict(te[FEATURES]),
                           temporal.predict_proba(te[FEATURES])[:, 1]),
            }

    model_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, model_path)
    (model_path.parent / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    logger.info(f"Model saved to {model_path}. Metrics: {metrics}")
    return metrics


if __name__ == "__main__":
    train_and_save_model()
