import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Generic, TypeVar

import pyarrow as pa

from common.classes import Dataset, Snapshot
from common.enums import DataStageType
from common.types import DatasetConfig
from config.big_lake import GCPBigLakeConfig
from ingest.http_client import HttpClient
from ingest.models.base import BaseRecord
from ingest.write_strategy import BronzeTable
from lakehouse import catalog as lakehouse_catalog

ConfigT = TypeVar("ConfigT", bound=DatasetConfig)
RecordT = TypeVar("RecordT", bound=BaseRecord)


@dataclass
class Ingestor(ABC, Generic[ConfigT, RecordT]):
    dataset: Dataset
    config: ConfigT
    lakehouse_config: GCPBigLakeConfig
    bronze_table: BronzeTable
    http: HttpClient  # retries live here, not in the ingestor
    snapshot: Snapshot  # the scheduled day this run is for (ADR-019)
    name: str = field(init=False)
    logger: logging.Logger = field(init=False)

    def __post_init__(self) -> None:
        self.name = self.__class__.__name__
        self.logger = logging.getLogger(self.name)

    @abstractmethod
    def load(self) -> list[RecordT]:
        raise NotImplementedError

    def handle_result(self, data: list[RecordT]) -> None:
        if not data:
            raise RuntimeError(f"{self.name} fetched no records")
        self.logger.info(f"{self.name} fetched {len(data)} records")
        self.store(data)

    def store(self, data: list[RecordT]) -> None:
        # lakehouse.setup has already synced the table to its declaration, so it is not synced here
        catalog = lakehouse_catalog.open_catalog(self.lakehouse_config)
        table = catalog.load_table(self.lakehouse_config.table_id(DataStageType.BRONZE, self.dataset))
        rows = [r.to_row() for r in data]
        schema = table.schema().as_arrow()
        # from_pylist with a schema drops keys it does not name; a record field the table lacks must fail instead
        undeclared = {column for row in rows for column in row} - set(schema.names)
        if undeclared:
            raise ValueError(f"{self.name} records have columns the Bronze table lacks: {sorted(undeclared)}")
        # Types come from the table: inferred from the values, a column that is None in every record is a null
        # type, which Iceberg v2 cannot store
        self.bronze_table.write(table, pa.Table.from_pylist(rows, schema=schema))
        self.logger.info(f"Written {len(rows)} {self.name} records to Bronze")

    def already_fetched(self) -> bool:
        # Fetching a day twice is harmless, Silver keeps the latest copy; override it where a fetch is scarce
        return False

    def snapshot_in_bronze(self) -> bool:
        # A snapshot is written whole or not at all, so one row means the day is complete
        catalog = lakehouse_catalog.open_catalog(self.lakehouse_config)
        table = catalog.load_table(self.lakehouse_config.table_id(DataStageType.BRONZE, self.dataset))
        same_day = f"snapshot_at = '{self.snapshot.at.isoformat()}'"
        return table.scan(row_filter=same_day, selected_fields=("snapshot_at",), limit=1).to_arrow().num_rows > 0

    def run(self) -> None:
        # Every source serves only its current state, so a past day cannot be fetched (ADR-019); without the skip a
        # backfill run fetches today's data and Airflow shows a success for a day nothing was fetched for (#61)
        if self.snapshot.is_backfill():
            self.logger.warning(
                f"Skipping {self.name}: snapshot_at {self.snapshot.at.isoformat()} is in the past and the source "
                f"only serves its current state, so it cannot be backfilled (ADR-019)."
            )
            return
        if self.already_fetched():
            self.logger.info(f"Skipping {self.name}: Bronze already has {self.snapshot.at.date()}")
            return
        self.logger.info(f"Starting load for {self.name}...")
        self.handle_result(self.load())
