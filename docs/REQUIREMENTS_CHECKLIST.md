# Requirement checklist vs. the final-delivery PDF

Legend: OK = implemented and covered by a test or by code inspection; PARTIAL = implemented with a documented limitation; RUN = needs a manual run on the group's machine.

| PDF requirement | Status | Where |
|---|---|---|
| 1. Continue the project; 3 sources accessed by Airflow; roles and links explained | OK / PARTIAL (Source 2 spatial data is synthetic) | `src/etl/extract.py`, TECHNICAL_REPORT §2 |
| 2. DAG with distinct extract / transform / merge / validate / load tasks; reproducible; EDA notebooks included | OK (RUN to see it in the Airflow UI) | `dags/cali_mobility_etl_dag.py`, `src/pipeline/tasks.py`, `notebooks/` |
| 3. Great Expectations in the DAG, results recorded, critical failures block loading | OK | `src/quality/validator.py`, suite JSON, `dq_validation_log`; test `test_gate_blocks_invalid_data_and_load` |
| 3. Documented dimensional model; fact holds the published metric; grain; duplicate/re-run handling | OK | `database/schema.sql`, `src/etl/load.py`, TECHNICAL_REPORT §4; test `test_load_is_idempotent` |
| 4. Python Kafka producer, documented topic/message, reads the fact table, no target leakage | OK (RUN against a broker) | `streaming/producer.py`, `streaming/schema.py`; test `test_producer_events_follow_contract_and_never_leak` |
| 5. ML problem, preprocessing, train/test, serialized pipeline, limitations | OK | `ml/train_model.py`, `ml/features.py`, TECHNICAL_REPORT §6 |
| 6. Static report from the validated database with interpreted insights | OK | `reports/generate_static_report.py` |
| 7. Separate consumer app: loads the pipeline, predicts per valid message, feeds a live dashboard that is not driven by DB queries | OK (RUN against a broker; loop tested with an in-memory Kafka stand-in) | `streaming/consumer.py`, `dashboard/app.py`; tests in `tests/test_streaming.py` |
| 8. Technical document, README, diagram, `.gitignore`, visualizations | OK | `docs/`, `README.md`, `.gitignore`, `reports/` |

## Changes made after the review of the first version
1. `kafka/consumer.py` was a byte-for-byte copy of the producer -> real consumer written; folder renamed `streaming/` (name clash with `kafka-python`).
2. Great Expectations was never executed and its suite referenced non-existent columns -> real GE >=1.0 gate, severities, recorded results, load guard.
3. DAG had 3 coarse tasks and no Kafka task -> 11 tasks matching the PDF diagram.
4. Source 2 was not related to the fact -> linked through `dim_vehiculo_reporte`; limitations documented honestly.
5. Date parsing dropped rows silently (`dayfirst=True` on ISO dates) -> two-pass parser; row reconciliation raw -> clean -> loaded stored per run.
6. Static report had 2 charts and hard-coded conclusions -> 7 charts, computed findings, model metrics.
7. Dashboard did not refresh by itself and did not validate messages -> background consumer thread, auto-refresh, invalid-message panel.
8. EDA notebooks were 1-cell stubs -> real EDA notebooks (**if you still have the original delivery-1/2 notebooks, copy them over these two files**).
9. Docs claimed things the code did not do (consumer writing predictions, Airflow in docker-compose, report file names) -> docs rewritten to match; diagram regenerated.
