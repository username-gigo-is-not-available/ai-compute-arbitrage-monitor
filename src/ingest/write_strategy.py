from dataclasses import dataclass

import pyarrow as pa
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform

from lakehouse.partition import Partition


class AppendByDay:
    def __init__(self, column: str) -> None:
        self.partition = Partition(column, DayTransform())

    def partition_spec(self, schema: Schema) -> PartitionSpec:
        return self.partition.spec(schema)

    def write(self, table: Table, arrow_table: pa.Table) -> None:
        table.append(arrow_table)


@dataclass(frozen=True)
class BronzeTable:
    schema: Schema
    write_strategy: AppendByDay

    def partition_spec(self) -> PartitionSpec:
        return self.write_strategy.partition_spec(self.schema)

    def write(self, table: Table, arrow_table: pa.Table) -> None:
        self.write_strategy.write(table, arrow_table)
