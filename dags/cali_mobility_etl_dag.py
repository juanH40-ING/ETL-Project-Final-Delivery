"""Airflow DAG: Cali mobility ETL -> Great Expectations gate -> star schema -> model + Kafka.

                 +-> extract_accidents ------> transform_accidents ------+
   (start) ----> +-> extract_infrastructure -> transform_infrastructure -+-> merge_sources
                 +-> extract_weather --------> transform_weather --------+        |
                 +-> extract_homicides_history (Source 2, annual series) --+      v
                                                                                  validate_data_quality (GE)
                                                                                  |
                                                  extract_homicides_history ----> load_star_schema
                                                                                  |
                                                                  +---------------+---------------+
                                                                  v                               v
                                                        train_severity_model            publish_to_kafka

Run with PYTHONPATH pointing to the project root and AIRFLOW__CORE__DAGS_FOLDER=<root>/dags.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.pipeline import tasks

DEFAULT_ARGS = {
    "owner": "data-engineering-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

RUN = {"run_id": "{{ run_id }}"}   # templated: every DAG run gets its own staging folder


def op(task_id, fn, **kwargs):
    return PythonOperator(task_id=task_id, python_callable=fn, op_kwargs={**RUN, **kwargs})


with DAG(
    dag_id="cali_mobility_etl_ml_pipeline",
    default_args=DEFAULT_ARGS,
    description="Extract 3 sources -> transform -> merge -> GE validation -> star schema -> ML + Kafka",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,       # avoids two runs rewriting the same warehouse tables
    tags=["cali", "mobility", "etl", "ml", "kafka"],
) as dag:
    extract_s1 = op("extract_accidents", tasks.extract_accidents)
    extract_s2 = op("extract_infrastructure", tasks.extract_infrastructure)
    extract_s3 = op("extract_weather", tasks.extract_weather)
    extract_hist = op("extract_homicides_history", tasks.extract_homicides_history)

    transform_s1 = op("transform_accidents", tasks.transform_accidents)
    transform_s2 = op("transform_infrastructure", tasks.transform_infrastructure)
    transform_s3 = op("transform_weather", tasks.transform_weather)

    merge = op("merge_sources", tasks.merge_sources)
    validate = op("validate_data_quality", tasks.validate_data_quality)
    load = op("load_star_schema", tasks.load_star_schema)
    train = op("train_severity_model", tasks.train_model)
    publish = op("publish_to_kafka", tasks.publish_to_kafka, limit=200, delay_seconds=0.2)

    extract_s1 >> transform_s1
    extract_s2 >> transform_s2
    extract_s3 >> transform_s3
    [transform_s1, transform_s2, transform_s3] >> merge >> validate >> load
    extract_hist >> load
    load >> [train, publish]
