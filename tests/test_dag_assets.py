"""The marts DAG waits on exactly the assets the dataset DAGs emit, so a renamed asset cannot silently stop it.

Needs Airflow (the dev dependency group): skipped without it; CI runs it in the Airflow DAGs job.
"""

import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra" / "airflow" / "dags"))

from core_dag_factory import DagFactory
from marts_dag_factory import MartsDagFactory
from pipeline_config import PIPELINE_CONFIGS
from python_job_strategy import LocalPythonJobStrategy
from spark_job_strategy import LocalSparkJobStrategy
from transform_strategy import LocalTransformStrategy


class _FakeDbtAdapter:
    def seed(self, tag: str) -> str:
        return f"dbt seed --select {tag}"

    def run(self, tag: str) -> str:
        return f"dbt run --select {tag}"

    def test(self, tag: str, exclude: str | None = None) -> str:
        return f"dbt test --select {tag}" + (f" --exclude {exclude}" if exclude else "")


TRANSFORM = LocalTransformStrategy(dbt_adapter=_FakeDbtAdapter())


def test_marts_dag_waits_on_exactly_the_assets_the_dataset_dags_emit():
    emitted = set()
    for config in PIPELINE_CONFIGS:
        dag = DagFactory(
            pipeline_config=config,
            python_job_strategy=LocalPythonJobStrategy(),
            spark_job_strategy=LocalSparkJobStrategy(),
            transform_strategy=TRANSFORM,
        ).build()
        emitted |= {asset.name for task in dag.tasks for asset in task.outlets}

    marts = MartsDagFactory(pipeline_configs=PIPELINE_CONFIGS, transform_strategy=TRANSFORM).build()
    awaited = {asset.name for _, asset in marts.timetable.asset_condition.iter_assets()}

    assert emitted == awaited
    assert len(emitted) == len(PIPELINE_CONFIGS)


def test_dataset_dags_leave_mart_tests_to_the_marts_dag():
    # A mart test in a dataset DAG sees today's census in fct before the mart has it, fails, and blocks the marts
    # DAG for good (#62).
    for config in PIPELINE_CONFIGS:
        dag = DagFactory(
            pipeline_config=config,
            python_job_strategy=LocalPythonJobStrategy(),
            spark_job_strategy=LocalSparkJobStrategy(),
            transform_strategy=TRANSFORM,
        ).build()
        assert dag.get_task("test").bash_command == f"dbt test --select {config.dbt_tag} --exclude tag:marts+"

    marts = MartsDagFactory(pipeline_configs=PIPELINE_CONFIGS, transform_strategy=TRANSFORM).build()
    assert marts.get_task("test").bash_command == "dbt test --select tag:marts"


def test_marts_dag_loads_the_tdp_files_before_it_runs_the_models():
    marts = MartsDagFactory(pipeline_configs=PIPELINE_CONFIGS, transform_strategy=TRANSFORM).build()

    assert marts.get_task("seed").bash_command == "dbt seed --select tag:marts"
    assert marts.get_task("seed").downstream_task_ids == {"process"}
    assert marts.get_task("process").downstream_task_ids == {"test"}
