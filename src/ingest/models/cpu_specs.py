from datetime import datetime

from common.enums import CpuListType
from ingest.models.base import BaseRecord


class CpuSpecs(BaseRecord):
    snapshot_at: datetime
    list_name: CpuListType
    cpu_model_name: str
    tdp: str
    number_of_cores: str | None = None
