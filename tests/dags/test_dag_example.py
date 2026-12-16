"""Project DAG parsing and structural checks."""
from airflow.models import DagBag


def test_dag_bag_has_no_import_errors():
    dag_bag = DagBag(include_examples=False)
    assert dag_bag.import_errors == {}, dag_bag.import_errors


def test_nasa_dag_is_registered():
    dag_bag = DagBag(include_examples=False)
    assert "project1_nasa" in dag_bag.dags


def test_nasa_dag_has_tags_and_retry_policy():
    dag = DagBag(include_examples=False).get_dag("project1_nasa")
    assert dag.tags
    assert dag.default_args["retries"] == 2
    assert dag.default_args["retry_exponential_backoff"] is True


def test_nasa_task_dependencies_are_explicit():
    dag = DagBag(include_examples=False).get_dag("project1_nasa")
    expected = {
        "create_table": {"extract_apod"},
        "extract_apod": {"transform_apod_data"},
        "transform_apod_data": {"load_data_to_postgres"},
        "load_data_to_postgres": set(),
    }
    for task_id, downstream in expected.items():
        task = dag.get_task(task_id)
        assert task is not None
        assert task.downstream_task_ids == downstream


def test_extract_has_http_specific_retry_policy():
    dag = DagBag(include_examples=False).get_dag("project1_nasa")
    extract = dag.get_task("extract_apod")
    assert extract.retries == 3
    assert extract.retry_exponential_backoff is True
    assert extract.execution_timeout.total_seconds() == 120
