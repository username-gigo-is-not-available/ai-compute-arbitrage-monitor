from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, TimestamptzType

GPU_SPECS_BRONZE_SCHEMA = Schema(
    NestedField(field_id=1, name="gpu_model_name", field_type=StringType(), required=False),
    NestedField(field_id=2, name="vendor", field_type=StringType(), required=False),
    NestedField(field_id=3, name="gpu_memory_gb", field_type=StringType(), required=False),
    NestedField(field_id=4, name="tdp", field_type=StringType(), required=False),
    NestedField(field_id=5, name="tflops", field_type=StringType(), required=False),
    NestedField(field_id=6, name="snapshot_at", field_type=TimestamptzType(), required=False),
    NestedField(field_id=7, name="ingested_at", field_type=TimestamptzType(), required=False),
)
