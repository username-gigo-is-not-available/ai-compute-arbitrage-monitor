from pydantic import BaseModel


class KeyedApiConfig(BaseModel):
    api_key: str

    # Checked here, not when the config is built: setup builds these configs too, without the keys (#113)
    @property
    def header(self) -> dict[str, str]:
        if not self.api_key:
            raise RuntimeError(
                f"{type(self).__name__} has no API key: add it to .env locally, or to Secret Manager on GCP"
            )
        return {"Authorization": f"Bearer {self.api_key}"}
