import pytest

pytest.importorskip("airflow")


def test_dag_structure():
    from dags.cali_mobility_etl_dag import dag
    ids = {t.task_id for t in dag.tasks}
    assert {"extract_accidents", "extract_infrastructure", "extract_weather", "transform_accidents",
            "transform_infrastructure", "transform_weather", "merge_sources", "validate_data_quality",
            "load_star_schema", "train_severity_model", "publish_to_kafka"} <= ids
    assert "validate_data_quality" in dag.get_task("load_star_schema").upstream_task_ids
