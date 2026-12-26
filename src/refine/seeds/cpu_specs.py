from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial

from pyspark.sql import DataFrame, functions as F

from refine.assets.cleaning import empty_to_null, strip_non_ascii, trim_whitespace
from refine.assets.extraction import extract_pattern
from refine.assets.filtering import keep_latest_per_group
from refine.assets.patterns import NUMBER_PATTERN
from refine.base import Refiner

# Made for cloud providers, so Intel's and AMD's lists lack them; without the cores a two-CPU server would count as one CPU
CORES_NOT_LISTED: dict[str, int] = {
    "AMD EPYC 7B12": 64,
    "AMD EPYC 7R13": 48,
    "Intel Xeon E5-2673 v3": 12,
    "Intel Xeon E5-2673 v4": 20,
    "Intel Xeon E5-2682 v4": 16,
    "Intel Xeon E5-2686 v4": 18,
    "Intel Xeon E5-2696 v2": 12,
    "Intel Xeon E5-2696 v4": 22,
    "Intel Xeon Gold 6133": 20,
    "Intel Xeon Platinum 8163": 24,
    "Intel Xeon Platinum 8173M": 28,
}


def fill_cores_not_listed(df: DataFrame) -> DataFrame:
    for name, cores in CORES_NOT_LISTED.items():
        filled = F.when(F.col("cpu_model_name") == name, F.lit(cores)).otherwise(F.col("number_of_cores"))
        df = df.withColumn("number_of_cores", filled)
    return df


@dataclass
class CpuSpecsRefiner(Refiner):
    transform_steps: list[Callable[[DataFrame], DataFrame]] = field(
        default_factory=lambda: [
            strip_non_ascii,
            trim_whitespace,
            empty_to_null,
            partial(
                extract_pattern, source_column="tdp", target_column="tdp_watts", pattern=NUMBER_PATTERN, nullable=True
            ),
            fill_cores_not_listed,
            partial(keep_latest_per_group, group_by=["snapshot_at"], order_by="ingested_at"),
        ]
    )
