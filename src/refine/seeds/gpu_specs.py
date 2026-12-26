from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial

from pyspark.sql import DataFrame, functions as F

from refine.assets.cleaning import empty_to_null, strip_non_ascii, trim_whitespace
from refine.assets.extraction import extract_pattern
from refine.assets.filtering import keep_latest_per_group
from refine.assets.gpu_names import VAST_AI_NAME_RULES, apply_rules
from refine.assets.patterns import NUMBER_PATTERN
from refine.base import Refiner

# Applied before VAST_AI_NAME_RULES: "NVIDIA GeForce RTX 3060 Mobile" -> "RTX 3060 laptop"
GPUARK_NAME_RULES: list[tuple[str, str]] = [
    (r"^NVIDIA (GeForce )?", ""),
    (r" \d+ GB$", ""),
    (r" Mobile Ada Generation", "Ada laptop"),
    (r" Mobile$", " laptop"),
    (r"^(Tesla (V100S?|P100)) (SXM\d|PCIe|DGXS)$", "$1"),
    (r"^Tesla T4G$", "T4G"),
    (r"^(A100|A800|H100) PCIe$", "$1 PCIE"),
    (r"^(A\d\d) PCIe$", "$1"),
    (r"^H100 SXM5$", "H100 SXM"),
    (r"^H200 SXM$", "H200"),
    (r"^(P10\d)-(\d{3})$", "$1$2"),
    (r"^CMP 100HX-210$", "CMP 100210"),
    (r"^TITAN (RTX|V|Xp)$", "Titan $1"),
    (r"^RTX PRO 6000 Blackwell$", "RTX PRO 6000 WS"),
    (r" Blackwell Server$", " S"),
    (r" V2$", " v2"),
]

# (our name, memory) -> watts. GPUArk's value is wrong here: GetDeploying's list and the median host both say this one
# (2026-12-26). The A16 is four GPUs on one 250 W card.
TDP_CORRECTIONS: dict[tuple[str, int], float] = {
    ("B300", 144): 1100.0,
    ("Tesla V100", 32): 300.0,
    ("RTX PRO 4000", 24): 145.0,
    ("A16", 16): 62.5,
}


# NVIDIA's own cards: board partners' versions have no vendor, and the marketplaces don't say which board a GPU is
def keep_nvidia(df: DataFrame) -> DataFrame:
    return df.filter(F.col("vendor") == "nvd")


def rename_gpus_as_vast_ai(df: DataFrame) -> DataFrame:
    name = apply_rules(F.col("gpu_model_name"), GPUARK_NAME_RULES + VAST_AI_NAME_RULES)
    return df.withColumn("gpuark_model_name", F.col("gpu_model_name")).withColumn("gpu_model_name", name)


def drop_unknown_tdp(df: DataFrame) -> DataFrame:
    return df.filter(F.col("tdp_watts").isNotNull())


def correct_tdp(df: DataFrame) -> DataFrame:
    for (name, memory_gb), watts in TDP_CORRECTIONS.items():
        is_wrong = (F.col("gpu_model_name") == name) & (F.col("gpu_memory_gb") == memory_gb)
        df = df.withColumn("tdp_watts", F.when(is_wrong, F.lit(watts)).otherwise(F.col("tdp_watts")))
    return df


@dataclass
class GpuSpecsRefiner(Refiner):
    transform_steps: list[Callable[[DataFrame], DataFrame]] = field(
        default_factory=lambda: [
            strip_non_ascii,
            trim_whitespace,
            empty_to_null,
            keep_nvidia,
            rename_gpus_as_vast_ai,
            partial(
                extract_pattern, source_column="tdp", target_column="tdp_watts", pattern=NUMBER_PATTERN, nullable=True
            ),
            drop_unknown_tdp,
            correct_tdp,
            partial(keep_latest_per_group, group_by=["snapshot_at"], order_by="ingested_at"),
        ]
    )
