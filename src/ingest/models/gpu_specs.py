from datetime import datetime

from ingest.models.base import BaseRecord


class GpuSpecs(BaseRecord):
    snapshot_at: datetime
    gpu_model_name: str
    vendor: str
    gpu_memory_gb: str
    tdp: str
    tflops: str
