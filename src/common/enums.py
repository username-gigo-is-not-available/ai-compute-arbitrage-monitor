from enum import StrEnum, auto


class ExecutionType(StrEnum):
    LOCAL = auto()
    GCP = auto()


class CloudRunJobType(StrEnum):
    DBT = auto()
    PYTHON = auto()


class DataStageType(StrEnum):
    BRONZE = auto()
    SILVER = auto()
    GOLD = auto()


class DatasetType(StrEnum):
    SOURCES = auto()
    SEEDS = auto()


class DatasetName(StrEnum):
    VAST_AI_OFFERS = auto()
    CLORE_AI_MACHINES = auto()
    EXCHANGE_RATES = auto()
    ELECTRICITY_TARIFF_TIERS = auto()
    ELECTRICITY_TARIFF_FEES = auto()
    ELECTRICITY_TARIFF_BLOCKS = auto()
    ELECTRICITY_TARIFF_WINDOW_SCHEDULE = auto()
    GPU_SPECS = auto()
    CPU_SPECS = auto()


class CpuListType(StrEnum):
    CPU_POWER = auto()
    INTEL = auto()
    AMD_DESKTOP = auto()
    AMD_SERVER = auto()


class VerificationStatusType(StrEnum):
    VERIFIED = "verified"
    UNVERIFIED = "unverified"
    DEVERIFIED = "deverified"


class ConsumerCategoryType(StrEnum):
    HOUSEHOLD = auto()
    BUSINESS = auto()


class TariffWindowType(StrEnum):
    HIGH = auto()
    LOW = auto()


class OfferType(StrEnum):
    ON_DEMAND = auto()
    BID = auto()
    RESERVED = auto()

    @property
    def api_value(self) -> str:
        # Vast.ai's /bundles spells the type with a hyphen ("on-demand").
        return self.value.replace("_", "-")
