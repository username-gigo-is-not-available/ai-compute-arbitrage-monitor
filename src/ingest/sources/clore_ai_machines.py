from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError

from config.apis.clore_ai import CloreAIConfig
from ingest.base import Ingestor
from ingest.models.clore_ai_machine import CloreAIMachine


@dataclass
class CloreAIMachinesIngestor(Ingestor[CloreAIConfig, CloreAIMachine]):
    def already_fetched(self) -> bool:
        # The cloud schedule's second run of the day is only a retry (ADR-028)
        return self.snapshot_in_bronze()

    def load(self) -> list[CloreAIMachine]:
        ingested_at = datetime.now(UTC)
        # One response holds the whole market, one row per machine; no key needed
        data: dict[str, Any] = self.http.get(self.config.url).json()
        if data["code"] != 0:
            raise RuntimeError(f"Clore.ai answered with code {data['code']}")
        machines = [self.parse(data=row, ingested_at=ingested_at) for row in data["servers"]]
        return [machine for machine in machines if machine]

    def parse(self, data: dict[str, Any], ingested_at: datetime) -> CloreAIMachine | None:
        try:
            specs, network, price = data["specs"], data["specs"]["net"], data["price"]
            on_demand, spot, in_usd = price["on_demand"], price["spot"], price["usd"]
            # false when the host rents the machine only as a whole
            partial_rental = data.get("partial_gpu_rental") or {}
            return CloreAIMachine(
                snapshot_at=self.snapshot.at,
                ingested_at=ingested_at,
                machine_id=data["id"],
                host_id=data["owner"],
                on_demand_price_usd_per_day=on_demand.get("USD-Blockchain"),
                on_demand_price_btc_per_day=on_demand.get("bitcoin"),
                on_demand_price_clore_per_day=on_demand.get("CLORE-Blockchain"),
                on_demand_price_btc_in_usd_per_day=in_usd.get("on_demand_btc"),
                on_demand_price_clore_in_usd_per_day=in_usd.get("on_demand_clore"),
                spot_price_usd_per_day=spot.get("USD-Blockchain"),
                spot_price_btc_per_day=spot.get("bitcoin"),
                spot_price_clore_per_day=spot.get("CLORE-Blockchain"),
                gpu_model_names=data["gpu_array"],
                gpu_memory_gb=specs.get("gpuram"),
                gpu_power_limits_watts=specs.get("pl"),
                gpu_stock_power_limits_watts=specs.get("stock_pl"),
                gpu_max_cuda_version_supported=data.get("cuda_version"),
                rented_flag=data["rented"],
                number_of_available_gpus=partial_rental.get("available_gpus"),
                maximum_rental_hours=data.get("mrl"),
                motherboard_model_name=specs.get("mb"),
                cpu_model_name=specs.get("cpu"),
                cpu_cores_and_threads=specs.get("cpus"),
                ram_gb=specs.get("ram"),
                disk_model_name_and_space=specs.get("disk"),
                disk_bandwidth_mbytes_per_sec=specs.get("disk_speed"),
                pcie_generation=specs.get("pcie_rev"),
                pcie_width=specs.get("pcie_width"),
                network_download_mbits_per_sec=network.get("down"),
                network_upload_mbits_per_sec=network.get("up"),
                country_code=network.get("cc"),
                reliability_score=data.get("reliability"),
                rating_average=data["rating"].get("avg"),
                number_of_ratings=data["rating"].get("cnt"),
            )
        except (KeyError, ValueError, TypeError, AttributeError, ValidationError) as e:
            self.logger.warning(f"Could not parse machine {data.get('id')}: {e}")
            return None
