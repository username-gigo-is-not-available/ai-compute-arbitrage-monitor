from collections.abc import Callable
from dataclasses import dataclass

from common.classes import Dataset
from common.enums import DatasetName, DatasetType
from common.types import DatasetConfig
from config.loader import ConfigLoader


# The one list of datasets: each stage's registry adds only its own parts, and the DAG builds one pipeline per entry
@dataclass(frozen=True)
class DatasetDeclaration:
    name: DatasetName
    dataset_type: DatasetType
    config: Callable[[ConfigLoader], DatasetConfig]
    description: str

    @property
    def dataset(self) -> Dataset:
        return Dataset(dataset_name=self.name, dataset_type=self.dataset_type)


DATASETS: dict[DatasetName, DatasetDeclaration] = {
    DatasetName.VAST_AI_OFFERS: DatasetDeclaration(
        DatasetName.VAST_AI_OFFERS, DatasetType.SOURCES, ConfigLoader.get_vast_ai, "Vast.ai compute offers"
    ),
    DatasetName.CLORE_AI_MACHINES: DatasetDeclaration(
        DatasetName.CLORE_AI_MACHINES, DatasetType.SOURCES, ConfigLoader.get_clore_ai, "Clore.ai machines"
    ),
    DatasetName.EXCHANGE_RATES: DatasetDeclaration(
        DatasetName.EXCHANGE_RATES, DatasetType.SOURCES, ConfigLoader.get_exchange_rate, "MKD/USD exchange rate"
    ),
    DatasetName.ELECTRICITY_TARIFF_TIERS: DatasetDeclaration(
        DatasetName.ELECTRICITY_TARIFF_TIERS, DatasetType.SEEDS, ConfigLoader.get_evn, "EVN tariff tiers"
    ),
    DatasetName.ELECTRICITY_TARIFF_FEES: DatasetDeclaration(
        DatasetName.ELECTRICITY_TARIFF_FEES, DatasetType.SEEDS, ConfigLoader.get_evn, "EVN tariff fees"
    ),
    DatasetName.ELECTRICITY_TARIFF_BLOCKS: DatasetDeclaration(
        DatasetName.ELECTRICITY_TARIFF_BLOCKS, DatasetType.SEEDS, ConfigLoader.get_evn, "EVN tariff blocks"
    ),
    DatasetName.ELECTRICITY_TARIFF_WINDOW_SCHEDULE: DatasetDeclaration(
        DatasetName.ELECTRICITY_TARIFF_WINDOW_SCHEDULE,
        DatasetType.SEEDS,
        ConfigLoader.get_evn,
        "EVN tariff window schedule",
    ),
    DatasetName.GPU_SPECS: DatasetDeclaration(
        DatasetName.GPU_SPECS, DatasetType.SEEDS, ConfigLoader.get_gpuark, "GPUArk GPU specs"
    ),
    DatasetName.CPU_SPECS: DatasetDeclaration(
        DatasetName.CPU_SPECS, DatasetType.SEEDS, ConfigLoader.get_codecarbon, "CodeCarbon CPU specs"
    ),
}
