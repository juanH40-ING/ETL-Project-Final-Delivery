# ETL Project - Final Delivery: Cali Mobility Data Warehouse & Real-Time Crash-Severity Streaming

**Authors:** Laura Torres, Juliana Toro Serrano - Data Engineering and AI, Universidad Autónoma de Occidente (ETL, G51)

One data architecture, two ways of creating value:

* **Analytical path** - Airflow batch ETL (3 sources) -> Great Expectations quality gate -> SQLite star schema -> static Python report + EDA notebooks.
* **Operational path** - a scikit-learn pipeline predicts whether a reported crash will involve injured/dead victims (`es_grave`); a Kafka producer replays fact-table records, a Kafka consumer scores every valid message, and a Streamlit dashboard shows the predictions live.

![architecture](docs/architecture_diagram.png)

Full documentation: [`docs/TECHNICAL_REPORT.md`](docs/TECHNICAL_REPORT.md) - requirement-by-requirement status: [`docs/REQUIREMENTS_CHECKLIST.md`](docs/REQUIREMENTS_CHECKLIST.md).

## Repository layout

```text
dags/                  Airflow DAG (extract x3 -> transform x3 -> merge -> GE validation -> load -> train + Kafka publish)
src/etl/               extract.py, transform.py (per-source + merge), load.py (idempotent star-schema load), run_pipeline.py
src/pipeline/tasks.py  task functions shared by the DAG and the plain-Python runner
src/quality/           Great Expectations gate + recording of results
great_expectations/    expectation suite (JSON, each check tagged critical / warning)
database/schema.sql    star schema DDL, audit tables, analytical views
ml/                    features.py (model contract), train_model.py, models/*.pkl + metrics.json
streaming/             schema.py (message contract), producer.py, consumer.py (scoring engine)
dashboard/app.py       real-time Streamlit dashboard driven by the Kafka consumer
reports/               static report generator (+ static_output/)
notebooks/             EDA 1 (crashes + victims) and EDA 2 (weather API + features)
tests/                 pytest suite (runs without Kafka/Airflow)
docs/                  technical report, architecture diagram (png/svg/dot), requirements checklist
```

## Setup

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
export PYTHONPATH=.                                     # Windows PowerShell: $env:PYTHONPATH="."
```

Put the real raw files in `data/raw/` (they are git-ignored because of their size):
`siniestralidad_2016_2024.csv` (latin1, `;`) and `homicidios_en_accidentes_de_transito_segun_condicion_de_victima_en_el_municipio_de_santiago_de_2.csv`.
If they are missing, `extract.py` generates a small reproducible **synthetic** fallback so the pipeline still runs end-to-end (useful for CI; not for conclusions).

## Run it

**1. Batch pipeline** (extract, transform, merge, Great Expectations gate, load, train model)
```bash
python -m src.etl.run_pipeline            # add --no-train to skip training
```
or with Airflow (DAG `cali_mobility_etl_ml_pipeline`):
```bash
pip install -r requirements-airflow.txt
export AIRFLOW_HOME=$PWD/airflow_home AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags PYTHONPATH=$PWD
airflow standalone                        # UI on :8080, or:  airflow dags test cali_mobility_etl_ml_pipeline 2026-01-01
```

**2. Static analytical report**
```bash
python -m reports.generate_static_report  # -> reports/static_output/mobility_analytical_report.{md,html} + PNGs
```

**3. Real-time path** (3 terminals, Kafka first)
```bash
docker-compose up -d                                    # Kafka + Zookeeper
streamlit run dashboard/app.py                          # terminal A: dashboard (embeds the Kafka consumer)
python -m streaming.producer --limit 200 --delay 0.5    # terminal B: start AFTER the dashboard is open
python -m streaming.consumer --from-beginning           # optional: stand-alone CLI consumer that also stores predictions
```
The consumers join the topic at the latest offset, so start them before the producer (or use `--from-beginning` for the CLI).

**4. Tests**
```bash
pytest -q                                 # 12 tests; use a temp warehouse, no Kafka or Airflow needed
```

## Key decisions

| Decision | Why |
|---|---|
| Great Expectations suite with `critical` / `warning` severity | Critical failures raise inside the DAG **before** any table is touched; warnings are only recorded. Results go to `dq_validation_log` and `data/validation_results/*.json`. |
| `load_star_schema` checks a gate marker written by the validation task | Defence in depth: even a manual run of the load task cannot bypass validation. |
| Single-transaction "delete + reload" load | A repeated DAG run produces the same snapshot; any failure rolls everything back; `fact_predicciones_streaming` is never touched. |
| Fact table = one row per `incident_id`; metric = binary `es_grave` | Published to Kafka as *features only*; `es_grave` / `tipo_confirmado*` are never in a message. |
| Source 2 linked through `dim_vehiculo_reporte` (`fatalidad_hist_pct`) | The 2004-2021 series has no spatial keys, so it is joined by road-user group (pedestrian / motorcyclist / cyclist) instead of fabricating a spatial join. |
| Model + preprocessing in ONE sklearn `Pipeline` serialized with joblib | The consumer loads it once and applies identical transforms; no retraining per message. |
| Dashboard reads the consumer, not the database | A background `ScoringConsumer` thread feeds in-memory state; the page re-runs every N seconds. |
| Folder named `streaming/`, not `kafka/` | A local `kafka/` package shadows the `kafka-python` library and breaks `python -m kafka.producer`. |

## Known limitations (read before presenting)

* **Weather is an hour-of-day profile** built from the last 7 days of the Open-Meteo API and joined by hour to 2016-2024 crashes. It is not the weather of each crash; weather effects must not be read as causal.
* **Source 2 has no spatial detail.** `zona`, `via_tipo` and `traffic_density_index` come from a reproducible synthetic fallback unless a spatial dataset is supplied; `comuna`/`barrio` are often missing in Source 1 (default `Sin comuna en fuente`).
* The raw crash file has no reliable hour of day (default `12`), which limits time-of-day analysis and the model.
* The shipped `ml/models/accident_severity_pipeline.pkl` / `metrics.json` come from the previous training run on the real data (accuracy 0.82, recall 0.82, precision 0.42, ROC-AUC 0.87, 120k-row sample). Re-run the pipeline to regenerate them with the new temporal hold-out metrics.
* The Kafka stream is a **simulation** (replay of fact rows), not CDC. Kafka and Airflow were not available in the authoring sandbox: their code paths are covered by tests with an in-memory Kafka stand-in and by import/structure checks, so run the demo once before presenting.
