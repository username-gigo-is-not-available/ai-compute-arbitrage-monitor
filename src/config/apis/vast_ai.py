import json

from common.enums import OfferType
from config.apis.keyed_api import KeyedApiConfig


class VastAIConfig(KeyedApiConfig):
    enabled: bool
    base_url: str
    limit: int
    census_range_count: int
    request_interval_seconds: float

    @property
    def url(self) -> str:
        return f"{self.base_url}/bundles"

    def params(self, start: int, end: int | None) -> dict[str, str]:
        ask_contract_id = {"gte": start} if end is None else {"gte": start, "lt": end}
        query = {"type": OfferType.ON_DEMAND.api_value, "limit": self.limit, "ask_contract_id": ask_contract_id}
        return {"q": json.dumps(query)}
