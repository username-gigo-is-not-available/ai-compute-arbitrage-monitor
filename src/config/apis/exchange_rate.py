from config.apis.keyed_api import KeyedApiConfig


class ExchangeRateConfig(KeyedApiConfig):
    enabled: bool
    base_url: str
    from_currency: str
    to_currency: str

    @property
    def url(self) -> str:
        return f"{self.base_url}/latest/{self.from_currency}"
