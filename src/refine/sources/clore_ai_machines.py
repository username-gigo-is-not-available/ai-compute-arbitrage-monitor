from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import Column, DataFrame, functions as F

from refine.assets.cleaning import empty_to_null, strip_non_ascii, trim_whitespace
from refine.assets.filtering import deduplicate_keep_latest, keep_latest_per_group
from refine.assets.gpu_names import VAST_AI_NAME_RULES, apply_rules
from refine.base import Refiner

# Applied in order: "ADATAx20SU650x20x20x 111.5GB" -> "ADATA SU650 111.5GB". Clore.ai sends some characters as codes, and
# cuts long names off, sometimes inside a code.
DISK_NAME_RULES: list[tuple[str, str]] = [
    (r"^(.*x2[089f].*?)x2?( [0-9.]+GB)$", "$1$2"),
    (r"x2f", "/"),
    (r"x28", "("),
    (r"x29", ")"),
    (r"x20", " "),
    (r" +", " "),
]


def vast_ai_name(name: Column) -> Column:
    return apply_rules(name, VAST_AI_NAME_RULES)


# Both marketplaces then share one GPU variant (ADR-032)
def rename_gpus_as_vast_ai(df: DataFrame) -> DataFrame:
    return df.withColumn("gpu_model_names", F.transform("gpu_model_names", vast_ai_name))


def decode_disk_names(df: DataFrame) -> DataFrame:
    return df.withColumn("disk_model_name_and_space", apply_rules(F.col("disk_model_name_and_space"), DISK_NAME_RULES))


def deduplicate_clore_ai_machines(df: DataFrame) -> DataFrame:
    df = keep_latest_per_group(df, group_by=["snapshot_at"], order_by="ingested_at")
    return deduplicate_keep_latest(df, group_by=["machine_id", "snapshot_at"], order_by="ingested_at")


@dataclass
class CloreAIMachinesRefiner(Refiner):
    transform_steps: list[Callable[[DataFrame], DataFrame]] = field(
        default_factory=lambda: [
            strip_non_ascii,
            trim_whitespace,
            empty_to_null,
            rename_gpus_as_vast_ai,
            decode_disk_names,
            deduplicate_clore_ai_machines,
        ]
    )
