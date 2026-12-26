from dataclasses import dataclass
from datetime import UTC, datetime

from common.enums import CpuListType
from config.apis.codecarbon import CodeCarbonConfig
from ingest.csv_base import CsvBaseIngestor
from ingest.models.cpu_specs import CpuSpecs


@dataclass(frozen=True)
class CpuList:
    name: CpuListType
    url: str
    cpu_column: str
    tdp_column: str
    cores_column: str | None


@dataclass
class CpuSpecsIngestor(CsvBaseIngestor[CodeCarbonConfig, CpuSpecs]):
    # cpu_power has the TDPs CodeCarbon itself uses, the other three have the cores
    def cpu_lists(self) -> list[CpuList]:
        return [
            CpuList(CpuListType.CPU_POWER, self.config.cpu_power_url, "Name", "TDP", None),
            CpuList(CpuListType.INTEL, self.config.intel_cpus_url, "cpu_name", "tdp", "total_cores"),
            CpuList(CpuListType.AMD_DESKTOP, self.config.amd_desktop_cpus_url, "Name", "Default TDP", "# of CPU Cores"),
            CpuList(CpuListType.AMD_SERVER, self.config.amd_server_cpus_url, "Name", "Default TDP", "# of CPU Cores"),
        ]

    def load(self) -> list[CpuSpecs]:
        ingested_at = datetime.now(UTC)
        return [
            self.parse(row=row, cpu_list=cpu_list, ingested_at=ingested_at)
            for cpu_list in self.cpu_lists()
            for row in self.fetch_rows(cpu_list.url)
        ]

    def parse(self, row: dict[str, str], cpu_list: CpuList, ingested_at: datetime) -> CpuSpecs:
        return CpuSpecs(
            snapshot_at=self.snapshot.at,
            ingested_at=ingested_at,
            list_name=cpu_list.name,
            cpu_model_name=row[cpu_list.cpu_column],
            tdp=row[cpu_list.tdp_column],
            number_of_cores=row[cpu_list.cores_column] if cpu_list.cores_column else None,
        )
