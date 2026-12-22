from pydantic import BaseModel


class CloreAIConfig(BaseModel):
    enabled: bool
    base_url: str

    @property
    def url(self) -> str:
        return f"{self.base_url}/marketplace"
