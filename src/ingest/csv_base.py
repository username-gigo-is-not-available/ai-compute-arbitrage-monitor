import csv
import io
from abc import ABC
from dataclasses import dataclass
from typing import Generic

from ingest.base import ConfigT, Ingestor, RecordT


@dataclass
class CsvBaseIngestor(Ingestor[ConfigT, RecordT], ABC, Generic[ConfigT, RecordT]):
    def fetch_rows(self, url: str) -> list[dict[str, str]]:
        # utf-8-sig: some of the lists start with a byte order mark, which would end up in the first column's name
        rows = list(csv.DictReader(io.StringIO(self.http.get(url).content.decode("utf-8-sig"))))
        if not rows:
            raise ValueError(f"{url} has no rows")
        return rows
