from pydantic import BaseModel


class GPUArkConfig(BaseModel):
    enabled: bool
    base_url: str

    # Their API gives the TDP only one GPU per call; this list has all of them
    @property
    def url(self) -> str:
        return f"{self.base_url}/datasets/gpuark-gpu-specs.csv"
