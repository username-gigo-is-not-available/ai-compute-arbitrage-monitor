import logging
import os
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from common.enums import CloudRunJobType, ExecutionType
from config.apis.clore_ai import CloreAIConfig
from config.apis.codecarbon import CodeCarbonConfig
from config.apis.evn import EVNConfig
from config.apis.exchange_rate import ExchangeRateConfig
from config.apis.gpuark import GPUArkConfig
from config.apis.vast_ai import VastAIConfig
from config.big_lake import GCPBigLakeConfig
from config.cloud_run import GCPCloudRunConfig
from config.cloud_storage import GCPCloudStorageConfig
from config.dataproc import GCPDataprocConfig
from config.dbt import DbtConfig
from config.http import HttpConfig

load_dotenv()


class ConfigLoader:
    def __init__(self, config_path: Path | None = None) -> None:
        self._raw = self._load_yaml(config_path or Path(os.getenv("SETTINGS_PATH", "settings.yaml")))

    def get_execution_type(self) -> ExecutionType:
        execution_type = self._raw.get("execution_type", "local")
        try:
            return ExecutionType(execution_type)
        except ValueError:
            allowed = ", ".join(e.value for e in ExecutionType)
            # A typo would build local tasks on Composer, which fail far from the cause (#123)
            raise ValueError(f"Unknown execution_type '{execution_type}' in settings; use one of: {allowed}") from None

    def get_evn(self) -> EVNConfig:
        evn_config: dict[str, Any] = self._raw["apis"]["evn"]
        return EVNConfig(
            enabled=evn_config["enabled"],
            tariff_tiers_url=evn_config["tariff_tiers_url"],
            tariff_system_url=evn_config["tariff_system_url"],
        )

    def get_vast_ai(self) -> VastAIConfig:
        vast_ai_config: dict[str, Any] = self._raw["apis"]["vast_ai"]
        return VastAIConfig(
            enabled=vast_ai_config["enabled"],
            base_url=vast_ai_config["base_url"],
            limit=vast_ai_config["limit"],
            census_range_count=vast_ai_config["census_range_count"],
            request_interval_seconds=vast_ai_config["request_interval_seconds"],
            api_key=os.getenv("VASTAI_API_KEY", ""),
        )

    def get_clore_ai(self) -> CloreAIConfig:
        clore_ai_config: dict[str, Any] = self._raw["apis"]["clore_ai"]
        return CloreAIConfig(enabled=clore_ai_config["enabled"], base_url=clore_ai_config["base_url"])

    def get_gpuark(self) -> GPUArkConfig:
        gpuark_config: dict[str, Any] = self._raw["apis"]["gpuark"]
        return GPUArkConfig(enabled=gpuark_config["enabled"], base_url=gpuark_config["base_url"])

    def get_codecarbon(self) -> CodeCarbonConfig:
        codecarbon_config: dict[str, Any] = self._raw["apis"]["codecarbon"]
        return CodeCarbonConfig(enabled=codecarbon_config["enabled"], base_url=codecarbon_config["base_url"])

    def get_exchange_rate(self) -> ExchangeRateConfig:
        exchange_rate_config: dict[str, Any] = self._raw["apis"]["exchange_rate"]
        return ExchangeRateConfig(
            enabled=exchange_rate_config["enabled"],
            base_url=exchange_rate_config["base_url"],
            from_currency=exchange_rate_config["from_currency"],
            to_currency=exchange_rate_config["to_currency"],
            api_key=os.getenv("EXCHANGE_RATE_API_KEY", ""),
        )

    def get_dataproc(self) -> GCPDataprocConfig:
        gcp_config: dict[str, Any] = self._raw["gcp"]
        return GCPDataprocConfig(
            project_id=os.environ["GCP_PROJECT_ID"],
            region_name=gcp_config["region_name"],
            image_tag=gcp_config["dataproc"]["image_tag"],
            runtime_packages=gcp_config["dataproc"]["runtime_packages"],
            subnetwork_name=gcp_config["dataproc"]["subnetwork_name"],
            service_account_email=gcp_config["dataproc"]["service_account_email"],
        )

    def get_http(self) -> HttpConfig:
        http_config: dict[str, Any] = self._raw["http"]
        return HttpConfig(
            timeout_seconds=http_config["timeout_seconds"],
            retry_count=http_config["retry_count"],
            retry_delay_seconds=http_config["retry_delay_seconds"],
        )

    def get_cloud_storage(self) -> GCPCloudStorageConfig:
        return GCPCloudStorageConfig(bucket_name=os.environ["GCS_BUCKET_NAME"])

    def get_dbt(self) -> DbtConfig:
        execution_type: ExecutionType = self.get_execution_type()
        dbt_config = self._raw["dbt"][execution_type.lower()]
        return DbtConfig(
            project_directory_path=dbt_config["project_directory_path"],
            profiles_directory_path=dbt_config["profiles_directory_path"],
            target_directory_path=dbt_config["target_directory_path"],
        )

    def get_big_lake(self) -> GCPBigLakeConfig:
        catalog_id = self._raw["gcp"]["big_lake"]["catalog_id"]
        project_id = os.environ["GCP_PROJECT_ID"]
        return GCPBigLakeConfig(
            catalog_id=catalog_id,
            project_id=project_id,
            warehouse=f"bl://projects/{project_id}/catalogs/{catalog_id}",
        )

    def get_cloud_run(self, job: CloudRunJobType) -> GCPCloudRunConfig:
        gcp_config: dict[str, Any] = self._raw["gcp"]
        return GCPCloudRunConfig(
            project_id=os.environ["GCP_PROJECT_ID"],
            region_name=gcp_config["region_name"],
            job_name=gcp_config["cloud_run"][job]["job_name"],
        )

    # Called once by each entry point, never on construction: Airflow builds ConfigLoaders while parsing DAGs (#126)
    def setup_logging(self) -> None:
        log_config = self._raw.get("logging", {})
        logging.basicConfig(
            level=log_config.get("level", "INFO"),
            format=log_config.get("format", "%(asctime)s - %(name)s - %(levelname)s - %(message)s"),
            force=True,
        )

    @staticmethod
    def _load_yaml(path: Path) -> dict:
        try:
            with open(path, encoding="utf-8") as f:
                raw = yaml.safe_load(f)
        except FileNotFoundError:
            raise FileNotFoundError(f"Settings file not found at {path.resolve()}; check SETTINGS_PATH") from None
        if not isinstance(raw, dict):
            raise TypeError(f"Settings file {path.resolve()} is empty or not a YAML mapping")
        return raw
