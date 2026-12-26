from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

CPU_SPECS_SILVER_SCHEMA = StructType(
    [
        StructField("list_name", StringType(), nullable=False),
        StructField("cpu_model_name", StringType(), nullable=False),
        StructField("tdp_watts", DoubleType(), nullable=True),
        StructField("number_of_cores", IntegerType(), nullable=True),
        StructField("snapshot_at", TimestampType(), nullable=False),
    ]
)
