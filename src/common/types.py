from config.apis.clore_ai import CloreAIConfig
from config.apis.codecarbon import CodeCarbonConfig
from config.apis.evn import EVNConfig
from config.apis.exchange_rate import ExchangeRateConfig
from config.apis.gpuark import GPUArkConfig
from config.apis.vast_ai import VastAIConfig

DatasetConfig = VastAIConfig | CloreAIConfig | ExchangeRateConfig | EVNConfig | GPUArkConfig | CodeCarbonConfig
