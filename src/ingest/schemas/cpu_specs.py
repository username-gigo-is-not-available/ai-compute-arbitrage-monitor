from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, TimestamptzType

CPU_SPECS_BRONZE_SCHEMA = Schema(
    NestedField(field_id=1, name="list_name", field_type=StringType(), required=False),
    NestedField(field_id=2, name="cpu_model_name", field_type=StringType(), required=False),
    NestedField(field_id=3, name="tdp", field_type=StringType(), required=False),
    NestedField(field_id=4, name="number_of_cores", field_type=StringType(), required=False),
    NestedField(field_id=5, name="snapshot_at", field_type=TimestamptzType(), required=False),
    NestedField(field_id=6, name="ingested_at", field_type=TimestamptzType(), required=False),
)
