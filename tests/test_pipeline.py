import json
import sqlite3

import pandas as pd
import pytest

from src.pipeline import tasks
from src.quality.validator import DataQualityError, run_validation, validate_transformed_data
from src.utils.config import DB_PATH

RUN = "pytest_run"


@pytest.fixture(scope="module")
def pipeline_summary():
    from src.etl.run_pipeline import run_end_to_end_pipeline
    return run_end_to_end_pipeline(train_ml=True, run_id=RUN)


def q(sql):
    conn = sqlite3.connect(DB_PATH)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def test_all_three_sources_extracted(pipeline_summary):
    assert pipeline_summary["extract_accidents"] > 0
    assert pipeline_summary["extract_infrastructure"] > 0
    assert pipeline_summary["extract_weather"] > 0


def test_star_schema_loaded_and_reconciled(pipeline_summary):
    load = pipeline_summary["load"]
    assert load["loaded_fact_rows"] == load["clean_rows"] > 0
    assert q("SELECT COUNT(*) FROM fact_siniestros")[0][0] == load["loaded_fact_rows"]
    for t in ["dim_tiempo", "dim_ubicacion", "dim_vehiculo_reporte", "dim_clima"]:
        assert q(f"SELECT COUNT(*) FROM {t}")[0][0] > 0
    # no orphan foreign keys
    assert q("PRAGMA foreign_key_check") == []


def test_validation_results_are_recorded(pipeline_summary):
    rows = q("SELECT passed, critical_failed FROM dq_validation_log WHERE run_id = '%s'" % RUN)
    assert rows and rows[0] == (1, 0)
    assert q("SELECT COUNT(*) FROM etl_run_log")[0][0] >= 1


def test_load_is_idempotent(pipeline_summary):
    before = q("SELECT COUNT(*) FROM fact_siniestros")[0][0]
    tasks.load_star_schema(RUN)           # same run again
    tasks.load_star_schema(RUN)
    assert q("SELECT COUNT(*) FROM fact_siniestros")[0][0] == before
    assert q("SELECT COUNT(*) FROM (SELECT incident_id FROM fact_siniestros GROUP BY 1 HAVING COUNT(*) > 1)")[0][0] == 0


def test_gate_blocks_invalid_data_and_load(pipeline_summary):
    df = tasks._load(RUN, "enriched").copy()
    df.loc[df.index[:3], "incident_id"] = df.loc[df.index[0], "incident_id"]   # duplicate keys
    df.loc[df.index[5], "es_grave"] = 7                                         # invalid target
    report = run_validation(df, run_id="bad")
    assert report["passed"] is False and report["critical_failed"] >= 2
    with pytest.raises(DataQualityError):
        validate_transformed_data(df, run_id="bad_run")
    assert q("SELECT passed FROM dq_validation_log WHERE run_id='bad_run'") == [(0,)]

    # load refuses to run when the gate marker is missing (failed run)
    tasks.stage_dir("bad_run")
    with pytest.raises(DataQualityError):
        tasks.load_star_schema("bad_run")


def test_model_serialized_without_leakage(pipeline_summary):
    from ml.features import FEATURES, LEAKY_COLUMNS
    from src.utils.config import MODEL_PATH
    assert MODEL_PATH.exists()
    assert not set(FEATURES) & set(LEAKY_COLUMNS)
    m = pipeline_summary["ml_metrics"]
    assert 0.0 <= m["roc_auc"] <= 1.0   # synthetic fallback labels are random: only check it is computed


def test_source2_history_is_linked_to_the_fact_through_vehicle_dimension(pipeline_summary):
    from src.etl.load import load_to_warehouse
    hist = pd.DataFrame({"CONDICION_VICTIMA": ["PEATON", "MOTOCICLISTA", "CICLISTA", "TOTAL"],
                         "TOTAL": [60, 30, 10, 100]})
    load_to_warehouse(tasks._load(RUN, "enriched"), df_homicides_hist=hist, run_id="with_hist")
    rows = dict(q("SELECT DISTINCT vehiculos_implicados, fatalidad_hist_pct FROM dim_vehiculo_reporte "
                  "WHERE vehiculos_implicados LIKE '%oto%' AND clase_accidente <> 'Atropello'"))
    assert 30.0 in rows.values()          # motorcycles -> MOTOCICLISTA share
    assert q("SELECT total_2004_2021 FROM dim_victimas_historico WHERE condicion_victima='PEATON'") == [(60,)]
