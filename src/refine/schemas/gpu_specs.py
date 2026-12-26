from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

GPU_SPECS_SILVER_SCHEMA = StructType(
    [
        StructField("gpu_model_name", StringType(), nullable=False),
        StructField("gpuark_model_name", StringType(), nullable=False),
        StructField("gpu_memory_gb", DoubleType(), nullable=True),
        StructField("tdp_watts", DoubleType(), nullable=False),
        StructField("tflops", DoubleType(), nullable=True),
        StructField("snapshot_at", TimestampType(), nullable=False),
    ]
)
