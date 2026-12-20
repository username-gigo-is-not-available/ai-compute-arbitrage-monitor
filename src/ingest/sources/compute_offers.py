import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError

from common.enums import DataStageType, OfferType
from config.apis.vast_ai import VastAIConfig
from ingest.base import Ingestor
from ingest.models.vast_ai_offer import VastAIOffer
from lakehouse import catalog as lakehouse_catalog


@dataclass
class ComputeOffersIngestor(Ingestor[VastAIConfig, VastAIOffer]):
    rows_used: int = field(init=False, default=0)
    requests: int = field(init=False, default=0)

    def already_fetched(self) -> bool:
        # The daily quota fits one census (ADR-020), and the cloud schedule and the laptop both ask for it (ADR-028).
        # A census is written whole or not at all, so one row means the day is complete.
        catalog = lakehouse_catalog.open_catalog(self.lakehouse_config)
        table = catalog.load_table(self.lakehouse_config.table_id(DataStageType.BRONZE, self.dataset))
        same_day = f"snapshot_at = '{self.snapshot.at.isoformat()}'"
        return table.scan(row_filter=same_day, selected_fields=("snapshot_at",), limit=1).to_arrow().num_rows > 0

    def load(self) -> list[VastAIOffer]:
        ingested_at: datetime = datetime.now(UTC)
        rows = self.fetch_census()
        self.logger.info(f"Census of {len(rows)} offers used {self.rows_used} rows in {self.requests} requests")
        offers = [self.parse(data=row, ingested_at=ingested_at, offer_type=OfferType.ON_DEMAND) for row in rows]
        return [offer for offer in offers if offer]

    def fetch_census(self) -> list[dict[str, Any]]:
        # /bundles returns a random sample when more offers match than the limit (ADR-020). One request for the whole
        # market gives that sample; it is the map for splitting the market into ranges small enough to come back whole.
        data = self.request_range(start=0, end=None)
        if len(data) < self.config.limit:
            return data
        rows = []
        sample_ids = [row["ask_contract_id"] for row in data]
        for start, end in self.split_range(sample_ids):
            data = self.request_range(start, end)
            if len(data) >= self.config.limit:
                raise RuntimeError(
                    f"Range [{start}, {end}) came back full, so it may be a sample; raise census_range_count"
                )
            rows += data
        return rows

    def split_range(self, sample_ids: list[int]) -> list[tuple[int, int | None]]:
        # A cut after every step-th sampled id: the sample is densest where offers are, so each range holds about
        # market size / census_range_count offers. The first cut is after the smallest id, so no range is empty.
        ids = sorted(sample_ids)
        step = max(1, len(ids) // self.config.census_range_count)
        cuts = ids[step::step]
        ends: list[int | None] = [*cuts, None]
        return list(zip([0, *cuts], ends, strict=True))

    def request_range(self, start: int, end: int | None) -> list[dict[str, Any]]:
        data: dict[str, Any] = self.http.get(
            self.config.url, headers=self.config.header, params=self.config.params(start, end)
        ).json()
        time.sleep(self.config.request_interval_seconds)
        offers = data.get("offers", [])
        self.requests += 1
        self.rows_used += len(offers)
        self.logger.info(
            f"Range [{start}, {end}): {len(offers)} offers; {self.rows_used} rows used in {self.requests} requests"
        )
        return offers

    def parse(self, data: dict[str, Any], ingested_at: datetime, offer_type: OfferType) -> VastAIOffer | None:
        try:
            return VastAIOffer(
                snapshot_at=self.snapshot.at,
                ingested_at=ingested_at,
                offer_id=data.get("ask_contract_id"),
                machine_id=data.get("machine_id"),
                host_id=data.get("host_id"),
                offer_type=offer_type,
                gpu_price_usd_per_hr=data.get("dph_base"),
                total_price_usd_per_hr=data.get("discounted_dph_total"),
                minimum_bid_price_usd=data.get("min_bid", 0),
                storage_cost_usd_per_hr=data.get("storage_total_cost"),
                network_upload_cost_usd_per_gbit=data.get("inet_up_cost"),
                network_download_cost_usd_per_gbit=data.get("inet_down_cost"),
                deep_learning_score_per_usd=data.get("dlperf_per_dphtotal"),
                gpu_architecture=data.get("gpu_arch"),
                gpu_model_name=data.get("gpu_name"),
                gpu_memory_mb=data.get("gpu_ram"),
                gpu_tdp_watts=data.get("gpu_max_power"),
                number_of_offer_gpus=data.get("num_gpus", 1),
                gpu_fraction_of_machine=data.get("gpu_frac"),
                gpu_ids=data.get("gpu_ids"),
                gpu_max_cuda_version_supported=data.get("cuda_max_good"),
                gpu_tflops=data.get("total_flops"),
                gpu_bandwidth_gbytes_per_sec=data.get("gpu_mem_bw"),
                cpu_architecture=data.get("cpu_arch"),
                cpu_model_name=data.get("cpu_name"),
                number_of_cpu_cores=data.get("cpu_cores_effective"),
                cpu_clock_speed_ghz=data.get("cpu_ghz"),
                ram_mb=data.get("cpu_ram"),
                disk_model_name=data.get("disk_name"),
                disk_space_gb=data.get("disk_space"),
                disk_bandwidth_mbytes_per_sec=data.get("disk_bw"),
                pcie_generation=data.get("pci_gen"),
                pcie_bandwidth_gbytes_per_sec=data.get("pcie_bw"),
                network_download_mbits_per_sec=data.get("inet_down"),
                network_upload_mbits_per_sec=data.get("inet_up"),
                reliability_score=data.get("reliability2"),
                deep_learning_score=data.get("dlperf"),
                geolocation=data.get("geolocation"),
                verification_flag=data.get("verification"),
                rentable_flag=data.get("rentable"),
                rented_flag=data.get("rented"),
            )
        except (KeyError, ValueError, TypeError, ValidationError) as e:
            self.logger.warning(f"Could not parse offer {data.get('ask_contract_id')}: {e}")
            return None
