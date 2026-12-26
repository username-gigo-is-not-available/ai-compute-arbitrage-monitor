from typing import Any

from common.classes import Snapshot
from common.enums import DatasetName
from config.datasets import DATASETS
from config.loader import ConfigLoader
from ingest.base import Ingestor
from ingest.http_client import HttpClient
from ingest.seeds.cpu_specs import CpuSpecsIngestor
from ingest.seeds.electricity_tariff_blocks import ElectricityTariffBlocksIngestor
from ingest.seeds.electricity_tariff_fees import ElectricityTariffFeesIngestor
from ingest.seeds.electricity_tariff_tiers import ElectricityTariffTiersIngestor
from ingest.seeds.electricity_tariff_window_schedule import ElectricityTariffWindowScheduleIngestor
from ingest.seeds.gpu_specs import GpuSpecsIngestor
from ingest.sources.clore_ai_machines import CloreAIMachinesIngestor
from ingest.sources.exchange_rates import ExchangeRateIngestor
from ingest.sources.vast_ai_offers import VastAIOffersIngestor
from ingest.tables import BRONZE_TABLES

# Loading only (DML): the table's shape is in ingest.tables, type and settings in config.datasets
INGESTORS: dict[DatasetName, type[Ingestor[Any, Any]]] = {
    DatasetName.VAST_AI_OFFERS: VastAIOffersIngestor,
    DatasetName.CLORE_AI_MACHINES: CloreAIMachinesIngestor,
    DatasetName.EXCHANGE_RATES: ExchangeRateIngestor,
    DatasetName.ELECTRICITY_TARIFF_TIERS: ElectricityTariffTiersIngestor,
    DatasetName.ELECTRICITY_TARIFF_FEES: ElectricityTariffFeesIngestor,
    DatasetName.ELECTRICITY_TARIFF_BLOCKS: ElectricityTariffBlocksIngestor,
    DatasetName.ELECTRICITY_TARIFF_WINDOW_SCHEDULE: ElectricityTariffWindowScheduleIngestor,
    DatasetName.GPU_SPECS: GpuSpecsIngestor,
    DatasetName.CPU_SPECS: CpuSpecsIngestor,
}


def run_ingest(dataset_name: str, scheduled_at: str | None = None) -> None:
    name = DatasetName(dataset_name)
    declaration = DATASETS[name]
    loader = ConfigLoader()
    config = declaration.config(loader)
    if not config.enabled:
        return
    INGESTORS[name](
        dataset=declaration.dataset,
        config=config,
        lakehouse_config=loader.get_big_lake(),
        bronze_table=BRONZE_TABLES[name],
        http=HttpClient(loader.get_http()),
        snapshot=Snapshot.from_scheduled_at(scheduled_at),
    ).run()
