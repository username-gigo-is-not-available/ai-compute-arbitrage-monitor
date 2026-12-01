from __future__ import annotations

from abc import ABC, abstractmethod

from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import BaseOperator

from common.enums import ExecutionType
from config.cloud_storage import GCPCloudStorageConfig
from config.dataproc import GCPDataprocConfig
from config.loader import ConfigLoader
from config.versions import DATAPROC_RUNTIME_VERSION, DATAPROC_SPARK_PACKAGES

from pipeline_config import PipelineConfig


# Refine: started as a command, never imported, since it needs pyspark (ADR-028)
class SparkJobStrategy(ABC):
    @abstractmethod
    def build_operator(self, pipeline_config: PipelineConfig, package: str, task_id: str) -> BaseOperator:
        raise NotImplementedError

    @staticmethod
    def build_strategy(config: ConfigLoader) -> SparkJobStrategy:
        execution_type: ExecutionType = config.get_execution_type()
        if execution_type == ExecutionType.GCP:
            return DataprocSparkJobStrategy(
                dataproc_config=config.get_dataproc(), cloud_storage_config=config.get_cloud_storage()
            )
        elif execution_type == ExecutionType.LOCAL:
            return LocalSparkJobStrategy()
        else:
            raise NotImplementedError


class LocalSparkJobStrategy(SparkJobStrategy):
    # The same entry script Dataproc runs, in its own process
    @staticmethod
    def command(pipeline_config: PipelineConfig, package: str) -> str:
        return f"python -m {package}.main {pipeline_config.dataset_name}"

    def build_operator(self, pipeline_config: PipelineConfig, package: str, task_id: str) -> BaseOperator:
        return BashOperator(task_id=task_id, bash_command=self.command(pipeline_config, package))


class DataprocSparkJobStrategy(SparkJobStrategy):
    def __init__(self, dataproc_config: GCPDataprocConfig, cloud_storage_config: GCPCloudStorageConfig) -> None:
        self.dataproc_config = dataproc_config
        self.cloud_storage_config = cloud_storage_config

    def batch_config(self, pipeline_config: PipelineConfig, package: str) -> dict:
        return {
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{self.cloud_storage_config.bucket_name}/jobs/{package}/main.py",
                "args": [pipeline_config.dataset_name],
                "python_file_uris": [
                    f"gs://{self.cloud_storage_config.bucket_name}/jobs/modules.zip",
                ],
                "file_uris": [
                    f"gs://{self.cloud_storage_config.bucket_name}/jobs/config/settings.yaml",
                ],
            },
            "runtime_config": {
                "version": DATAPROC_RUNTIME_VERSION,
                "container_image": self.dataproc_config.image_tag,
                "properties": {
                    "spark.sql.parquet.compression.codec": "snappy",
                    "spark.jars.packages": ",".join(DATAPROC_SPARK_PACKAGES),
                },
            },
            "environment_config": {
                "execution_config": {
                    "subnetwork_uri": self.dataproc_config.subnetwork_name,
                    "service_account": self.dataproc_config.service_account_email,
                },
            },
        }

    # The task id keeps batch ids unique if another Dataproc task joins refine in the same DAG run. The try number
    # gives a retry its own batch: on the same id Dataproc says AlreadyExists and the operator re-attaches to the
    # failed batch, so the retry would never rerun refine.
    @staticmethod
    def generate_batch_id(pipeline_config: PipelineConfig, task_id: str) -> str:
        dataset = pipeline_config.dataset_name.replace("_", "-")
        return f"{task_id}-{dataset}-{{{{ ts_nodash | lower }}}}-{{{{ ti.try_number }}}}"

    def build_operator(self, pipeline_config: PipelineConfig, package: str, task_id: str) -> BaseOperator:
        return DataprocCreateBatchOperator(
            task_id=task_id,
            project_id=self.dataproc_config.project_id,
            region=self.dataproc_config.region_name,
            batch=self.batch_config(pipeline_config, package),
            batch_id=self.generate_batch_id(pipeline_config, task_id),
            deferrable=True,
        )
