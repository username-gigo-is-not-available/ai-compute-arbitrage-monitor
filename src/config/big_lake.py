from typing import ClassVar

from pydantic import BaseModel

from common.classes import Dataset
from common.enums import DatasetType, DataStageType


class GCPBigLakeConfig(BaseModel):
    REST_ENDPOINT: ClassVar[str] = "https://biglake.googleapis.com/iceberg/v1/restcatalog"

    catalog_id: str
    project_id: str
    warehouse: str

    @property
    def catalog_props(self) -> dict:
        return {
            "type": "rest",
            "uri": self.REST_ENDPOINT,
            "warehouse": self.warehouse,
            "header.x-goog-user-project": self.project_id,
        }

    @staticmethod
    def namespace(stage: DataStageType, dataset_type: DatasetType) -> str:
        return f"{stage.value}_{dataset_type.value}"

    def table_id(self, stage: DataStageType, dataset: Dataset) -> tuple[str, str]:
        return (self.namespace(stage, dataset.dataset_type), dataset.dataset_name.value)

    def spark_table(self, stage: DataStageType, dataset: Dataset) -> str:
        ns, tbl = self.table_id(stage, dataset)
        return f"{self.catalog_id}.{ns}.{tbl}"
