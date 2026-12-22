from datetime import datetime

from ingest.models.base import BaseRecord


# As Clore.ai reports it: prices are per day for the whole machine, power limits are the host's own settings
class CloreAIMachine(BaseRecord):
    # The scheduled day this snapshot is for; ingested_at is the fetch moment (ADR-019)
    snapshot_at: datetime

    machine_id: int
    host_id: int

    # A host picks the currencies it accepts; a price is null for the others
    on_demand_price_usd_per_day: float | None
    on_demand_price_btc_per_day: float | None
    on_demand_price_clore_per_day: float | None
    on_demand_price_btc_in_usd_per_day: float | None
    on_demand_price_clore_in_usd_per_day: float | None
    spot_price_usd_per_day: float | None
    spot_price_btc_per_day: float | None
    spot_price_clore_per_day: float | None

    # One name per GPU, so a machine with different GPUs lists each of them
    gpu_model_names: list[str]
    gpu_memory_gb: float | None
    gpu_power_limits_watts: list[float | None] | None
    gpu_stock_power_limits_watts: list[float | None] | None
    gpu_max_cuda_version_supported: str | None

    rented_flag: bool
    # Null when the machine is only rented whole; rented_flag then covers all of its GPUs
    number_of_available_gpus: int | None
    maximum_rental_hours: int | None

    motherboard_model_name: str | None
    cpu_model_name: str | None
    cpu_cores_and_threads: str | None
    ram_gb: float | None
    disk_model_name_and_space: str | None
    disk_bandwidth_mbytes_per_sec: float | None
    pcie_generation: int | None
    pcie_width: int | None

    network_download_mbits_per_sec: float | None
    network_upload_mbits_per_sec: float | None
    country_code: str | None

    reliability_score: float | None
    rating_average: float | None
    number_of_ratings: int | None
