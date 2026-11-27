# Technical Documentation - ETL Project: Final Delivery
**Program:** Data Engineering and Artificial Intelligence - Universidad Autónoma de Occidente (UAO) · **Course:** ETL (G51)
**Project:** Cali Mobility Data Warehouse & Real-Time Crash-Severity Streaming · **Authors:** Laura Torres, Juliana Toro Serrano

---
## 1. Updated architecture

![Architecture](architecture_diagram.png)

The diagram matches the code: every box is a file or DAG task listed in section 2-7 (`docs/architecture_diagram.dot` is the editable source).

```mermaid
flowchart LR
  S1[(Source 1: crashes CSV)] --> E1[extract_accidents] --> T1[transform_accidents]
  S2[(Source 2: victims 2004-2021 + spatial context)] --> E2[extract_infrastructure / homicides_history] --> T2[transform_infrastructure]
  S3((Source 3: Open-Meteo API)) --> E3[extract_weather] --> T3[transform_weather]
  T1 & T2 & T3 --> M[merge_sources] --> DQ{validate_data_quality - Great Expectations}
  DQ -- critical fail --> STOP[DAG task FAILED - nothing loaded]
  DQ -- pass --> L[load_star_schema] --> DW[(SQLite star schema)]
  DW --> REP[Static report + EDA]
  L --> TR[train_severity_model] --> PKL[[.pkl pipeline]]
  L --> PUB[publish_to_kafka] --> KT[[Kafka topic]] --> C[ScoringConsumer] --> PRED[(fact_predicciones_streaming)]
  PKL --> C
  C --> DASH[Streamlit dashboard]
```

## 2. Data sources and how they are combined

| # | Source | Role in the project | How it is used |
|---|---|---|---|
| 1 | `siniestralidad_2016_2024.csv` (371,003 crashes, `latin1`, `;`) - dataset of delivery 1 | Event-level facts: date, crash class, vehicles, reporting channel, confirmed outcome | Grain of `fact_siniestros`; defines the target `es_grave` |
| 2 | `homicidios_en_accidentes_de_transito_...csv` (annual deaths 2004-2021 by victim condition) + spatial context (`zona`, `via_tipo`, `traffic_density_index`) - dataset of delivery 2 | Historical vulnerability by road user; road context | (a) `dim_victimas_historico`; (b) linked to the fact through `dim_vehiculo_reporte.condicion_victima_ref / fatalidad_hist_pct` (vehicle/crash class -> pedestrian, motorcyclist or cyclist share of historical deaths); (c) spatial context joined on `(comuna, barrio)` |
| 3 | Open-Meteo API (Cali, `3.4516, -76.5320`) - public API of delivery 2 | Hourly temperature / rain / wind | 24-row hour-of-day profile joined on `hora_hecho` -> `dim_clima` |

All three sources are accessed by the DAG. **Documented issue / justified alternative:** the Source 2 CSV is an annual aggregate with no comuna/barrio or traffic metrics, so a deterministic synthetic spatial file (`cali_road_traffic_secondary.csv`, seeded RNG) supplies the spatial columns and the real series is used for the historical dimension. The API fallback (deterministic hourly profile) is used when there is no network. Both are logged as warnings. See limitations (section 9).

## 3. ETL pipeline steps and Airflow DAG design

Steps (`src/etl/`, orchestrated by `src/pipeline/tasks.py`):

1. **Extract** (`extract.py`) - read the CSVs (or fallback) and call the API.
2. **Transform per source** (`transform.py`) - Source 1: fix `latin1` damage, normalise missing markers (`.`, `SD`, empty) to explicit categories, parse dates (ISO first, then day-first; a single `dayfirst` call silently dropped rows), drop empty/duplicated `incident_id`, validate vehicle count (1-30), derive calendar features and `es_grave`. Source 2: one row per `(comuna, barrio)`, index clipped to [0,1]. Source 3: numeric hourly profile.
3. **Merge** - LEFT joins only; the task raises if the number of rows changes (grain protection). Defaults for missing context are documented in code.
4. **Validate** - Great Expectations (section 4).
5. **Load** - star schema (section 4). **Train** and **publish** run after the load.

DAG `cali_mobility_etl_ml_pipeline` (`dags/cali_mobility_etl_dag.py`), `@daily`, `catchup=False`, `max_active_runs=1`, `retries=2` (3 min):

```text
extract_accidents ------> transform_accidents ------\
extract_infrastructure -> transform_infrastructure --+-> merge_sources -> validate_data_quality -> load_star_schema -+-> train_severity_model
extract_weather --------> transform_weather --------/                       extract_homicides_history ------------^ +-> publish_to_kafka
```
Tasks exchange data through `data/airflow_staging/<run_id>/*.pkl` (templated `{{ run_id }}`), so every task is independently retryable and runs do not overwrite each other. The same functions power `python -m src.etl.run_pipeline`.
Configuration: paths and Kafka settings in `src/utils/config.py` (overridable by env vars `ETL_DATA_DIR`, `ETL_DB_PATH`, `ETL_MODEL_PATH`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_ACCIDENTS`).

## 4. Data quality and dimensional model

**Great Expectations (>=1.0)** - suite `great_expectations/expectations/cali_traffic_suite.json`, 21 expectations:
* *Critical* (17): row count, required column set, `incident_id` not-null + unique, date present, year 2016-2026, month 1-12, weekday 0-6, hour 0-23, `es_grave` not-null and in {0,1}, no `.` markers in `clase_accidente` / `tipo_confirmado_limpio`, density in [0,1], rain and wind >= 0.
* *Warning* (4): plausible temperature, vehicle count range, completeness of `numero_vehiculos`, target mean within [2%, 60%].

Every run is recorded in table `dq_validation_log` (full JSON per expectation) and `data/validation_results/dq_<run_id>.json`. A critical failure raises `DataQualityError` -> task `validate_data_quality` FAILS -> `load_star_schema` never starts. The load task additionally refuses to run unless the gate wrote its marker file. This is covered by `tests/test_pipeline.py::test_gate_blocks_invalid_data_and_load` (duplicate keys + invalid target are rejected and logged).

**Star schema** (`database/schema.sql`, SQLite):

| Table | Grain / content |
|---|---|
| `fact_siniestros` | **One row per reported incident (`incident_id`, unique).** Measures/attributes: `hora_hecho`, `numero_vehiculos`, `tipo_confirmado_limpio`, **`es_grave`** (published metric), FKs to the 4 dimensions, `fecha_carga_etl` |
| `dim_tiempo` | one row per calendar date |
| `dim_ubicacion` | `(comuna, barrio, via_tipo)` + zona, density index |
| `dim_vehiculo_reporte` | `(clase_accidente, vehiculos_implicados, medio_reporte)` + link to Source 2 history |
| `dim_clima` | hour of day (0-23) + temperature, precipitation, wind, rain flag |
| `dim_victimas_historico` | deaths 2004-2021 by victim condition (Source 2) |
| `fact_predicciones_streaming` | operational table written by the consumer (one row per `event_id`) |
| `dq_validation_log`, `etl_run_log` | audit: GE results; raw -> clean -> loaded row counts per run |

*Metric `es_grave`*: 1 = crash confirmed with injured or dead victims (13.7% of the real data), 0 = otherwise. Views `vw_siniestros_analitico`, `vw_resumen_anual_gravedad`, `vw_riesgo_por_vehiculo_clima` feed the static report.

**Repeated runs / duplicates.** `transform` removes duplicated `incident_id`; `load` empties the batch tables and reloads them inside ONE transaction (all-or-nothing; inserts use `executemany` on the same connection because `pandas.to_sql` would commit on its own), and UNIQUE constraints back it up. Re-running the DAG therefore yields the same snapshot (tested: loading the same run twice keeps the row count, no duplicate keys). Surrogate-key resolution is reconciled: if more than 0.1% of rows are lost the load rolls back, otherwise the loss is logged in `etl_run_log`. `fact_predicciones_streaming` and the audit tables are never deleted.

## 5. Kafka: topic, message, producer, consumer

* **Topic** `cali_traffic_incidents_stream`, JSON UTF-8, key = `incident_id`.
* **Producer** (`streaming/producer.py`): runs a read-only SQL join of `fact_siniestros` with the four dimensions selecting **only input features** (latest N rows, or `--random`), adds `event_id` (UUIDv4) and `event_timestamp` (UTC ISO-8601) and sends with `--delay` seconds between messages (`acks=all`). It is also the DAG task `publish_to_kafka`.
* **Message** (contract in `streaming/schema.py`, features in `ml/features.py`):

```json
{"event_id": "8f14e45f-...", "event_timestamp": "2026-11-21T21:15:00+00:00", "incident_id": "AI010195",
 "anio": 2024, "mes": 11, "dia_semana": 4, "es_fin_de_semana": 0, "hora_hecho": 12, "numero_vehiculos": 2.0,
 "comuna": "Sin comuna en fuente", "zona": "Urbana General", "via_tipo": "Avenida Principal", "traffic_density_index": 0.65,
 "clase_accidente": "Choque", "vehiculos_implicados": "MOTOCICLETA", "medio_reporte": "TELEFÓNICO 127",
 "temperature_c": 26.4, "precipitation_mm": 0.2, "wind_speed_kmh": 9.1}
```
`es_grave`, `tipo_confirmado` and `tipo_confirmado_limpio` are absent (no leakage); a message that contains them is rejected by the consumer.

* **Consumer** (`streaming/consumer.py`, class `ScoringConsumer`): loads the `.pkl` once; per message: decode -> validate contract (required fields, numeric types, no outcome columns; only `numero_vehiculos` may be null) -> `predict_proba` / `predict` on a one-row DataFrame -> alert tier (HIGH >= 0.65, MEDIUM >= 0.40, else LOW) -> `INSERT OR IGNORE` into `fact_predicciones_streaming` keyed by `event_id` (replays do not duplicate). Invalid messages are counted and logged, never scored. Run stand-alone (`python -m streaming.consumer`) or as the background thread of the dashboard.

## 6. Machine-learning model

* **Problem:** binary classification of `es_grave` at report time, to prioritise ambulance/agent dispatch.
* **Features (16)** - numeric: `anio, mes, dia_semana, es_fin_de_semana, hora_hecho, numero_vehiculos, traffic_density_index, temperature_c, precipitation_mm, wind_speed_kmh`; categorical: `clase_accidente, vehiculos_implicados, medio_reporte, comuna, zona, via_tipo`. Excluded as leaky: `es_grave`, `tipo_confirmado`, `tipo_confirmado_limpio`.
* **Preprocessing (inside the pipeline):** numeric -> median imputation + `StandardScaler`; categorical -> most-frequent imputation + `OneHotEncoder(handle_unknown="ignore")` (new categories at inference are safe).
* **Model:** `RandomForestClassifier(n_estimators=120, max_depth=14, min_samples_leaf=10, class_weight="balanced")` because the positive class is ~14%.
* **Evaluation:** stratified 80/20 hold-out with preprocessing fitted on train only; additionally a temporal hold-out (train on all years but the last, test on the last) is computed when at least two years exist. Metrics: accuracy, precision, recall, F1, ROC-AUC, PR-AUC, confusion matrix (`ml/models/metrics.json`).
* **Shipped result** (previous run on real data, 120k-row sample): accuracy 0.822, precision 0.423, recall 0.816, F1 0.557, ROC-AUC 0.874. The model favours recall: it catches most severe crashes but about 58% of its positive predictions are false alarms (precision 0.42) - adequate for triage, not for automated decisions.
* **Artifact:** `ml/models/accident_severity_pipeline.pkl` (joblib, full pipeline). Loading requires the same scikit-learn major version used to train it.
* **Limitations:** `hora_hecho` is defaulted when the source lacks it; weather is an hour-of-day proxy; `comuna`/`zona`/`via_tipo`/density are weak or synthetic; `anio` does not extrapolate to future years; trained on a 120k sample; no probability calibration; the stream replays historical records, so the live dashboard demonstrates mechanics, not real-world performance.

## 7. Static analytical report

`python -m reports.generate_static_report` queries the validated star schema (views + dimension tables) and writes 7 charts plus `mobility_analytical_report.md/.html`. Questions: (1) is severity improving over time, (2) when are crashes most severe, (3) which vehicle types/crash classes carry most risk, (4) do rainy hours differ, (5) which road users bear the historical fatality burden, (6) how good is the model. Findings, the data-quality status of the last run and the raw -> clean -> loaded reconciliation are **computed from the database**, not hard-coded, and the model section reads `metrics.json`. Output files from the original real-data run are kept in `reports/static_output/previous_run_real_data/`; regenerate after running the pipeline on the real CSVs.

## 8. Real-time dashboard and value generation

`dashboard/app.py` starts a cached background `ScoringConsumer` (own consumer group), shows KPIs (consumed / scored / invalid / predicted severe / average probability), a probability line chart, alert-level bars, a filterable live feed and invalid messages, and re-runs itself every 1-10 s. It never queries the dimensional model, so it is distinct from the static report.

* **Operational value (Kafka stream):** each new incident report is scored the moment it arrives; HIGH alerts let dispatchers prioritise ambulances and traffic agents while the report is still being handled.
* **Analytical value (dimensional model + static report):** the same validated warehouse supports trend, vehicle/class risk, time-of-day and historical-victim analysis for road-safety planning, and it is the training set of the model - so analytics and the operational model share one governed source of truth.

## 9. Assumptions and limitations
See README "Known limitations". In short: weather proxy, synthetic spatial fallback for Source 2, missing hour/comuna in Source 1, simulated stream, SQLite (move the same DDL to PostgreSQL for concurrent writers), Kafka/Airflow not executed in the authoring sandbox.
