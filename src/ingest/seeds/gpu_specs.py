from dataclasses import dataclass
from datetime import UTC, datetime

from config.apis.gpuark import GPUArkConfig
from ingest.csv_base import CsvBaseIngestor
from ingest.models.gpu_specs import GpuSpecs


@dataclass
class GpuSpecsIngestor(CsvBaseIngestor[GPUArkConfig, GpuSpecs]):
    def load(self) -> list[GpuSpecs]:
        ingested_at = datetime.now(UTC)
        return [
            GpuSpecs(
                snapshot_at=self.snapshot.at,
                ingested_at=ingested_at,
                gpu_model_name=row["name"],
                vendor=row["vendor"],
                gpu_memory_gb=row["ram"],
                tdp=row["tdp"],
                tflops=row["fp32_performance"],
            )
            for row in self.fetch_rows(self.config.url)
        ]
