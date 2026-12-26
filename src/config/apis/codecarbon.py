from pydantic import BaseModel


class CodeCarbonConfig(BaseModel):
    enabled: bool
    base_url: str

    @property
    def cpu_power_url(self) -> str:
        return f"{self.base_url}/cpu_power.csv"

    @property
    def intel_cpus_url(self) -> str:
        return f"{self.base_url}/cpu_dataset_builder/intel_cpu_ark_dataset.csv"

    @property
    def amd_desktop_cpus_url(self) -> str:
        return f"{self.base_url}/cpu_dataset_builder/amd_cpu_desktop_dataset.csv"

    @property
    def amd_server_cpus_url(self) -> str:
        return f"{self.base_url}/cpu_dataset_builder/amd_cpu_server_dataset.csv"
