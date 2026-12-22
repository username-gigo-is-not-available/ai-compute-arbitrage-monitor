from common.enums import DatasetName
from config.datasets import DATASETS
from config.loader import ConfigLoader
from refine.base import Refiner
from refine.init import initialize_spark
from refine.seeds.electricity_tariff_blocks import ElectricityTariffBlocksRefiner
from refine.seeds.electricity_tariff_fees import ElectricityTariffFeesRefiner
from refine.seeds.electricity_tariff_tiers import ElectricityTariffTiersRefiner
from refine.seeds.electricity_tariff_window_schedule import ElectricityTariffWindowScheduleRefiner
from refine.sources.clore_ai_machines import CloreAIMachinesRefiner
from refine.sources.compute_offers import ComputeOffersRefiner
from refine.sources.exchange_rates import ExchangeRatesRefiner
from refine.tables import SILVER_TABLES

# Loading only (DML): the table's shape is in refine.tables, type and settings in config.datasets
REFINERS: dict[DatasetName, type[Refiner]] = {
    DatasetName.COMPUTE_OFFERS: ComputeOffersRefiner,
    DatasetName.CLORE_AI_MACHINES: CloreAIMachinesRefiner,
    DatasetName.EXCHANGE_RATES: ExchangeRatesRefiner,
    DatasetName.ELECTRICITY_TARIFF_TIERS: ElectricityTariffTiersRefiner,
    DatasetName.ELECTRICITY_TARIFF_FEES: ElectricityTariffFeesRefiner,
    DatasetName.ELECTRICITY_TARIFF_BLOCKS: ElectricityTariffBlocksRefiner,
    DatasetName.ELECTRICITY_TARIFF_WINDOW_SCHEDULE: ElectricityTariffWindowScheduleRefiner,
}


def run_refine(dataset_name: str) -> None:
    name = DatasetName(dataset_name)
    declaration = DATASETS[name]
    loader = ConfigLoader()
    config = declaration.config(loader)
    if not config.enabled:
        return
    REFINERS[name](
        session=initialize_spark(),
        dataset=declaration.dataset,
        config=config,
        lakehouse_config=loader.get_big_lake(),
        silver_table=SILVER_TABLES[name],
    ).run()
