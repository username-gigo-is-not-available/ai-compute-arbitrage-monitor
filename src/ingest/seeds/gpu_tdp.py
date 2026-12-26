from dataclasses import dataclass
from datetime import UTC, datetime

from config.apis.gpuark import GPUArkConfig
from ingest.csv_base import CsvBaseIngestor
from ingest.models.gpu_tdp import GpuTdp


@dataclass
class GpuTdpIngestor(CsvBaseIngestor[GPUArkConfig, GpuTdp]):
    def load(self) -> list[GpuTdp]:
        ingested_at = datetime.now(UTC)
        return [
            GpuTdp(
                snapshot_at=self.snapshot.at,
                ingested_at=ingested_at,
                gpu_model_name=row["name"],
                vendor=row["vendor"],
                gpu_memory_gb=row["ram"],
                tdp=row["tdp"],
            )
            for row in self.fetch_rows(self.config.url)
        ]
