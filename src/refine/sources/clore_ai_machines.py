from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import Column, DataFrame, functions as F

from refine.assets.cleaning import empty_to_null, strip_non_ascii, trim_whitespace
from refine.assets.filtering import deduplicate_keep_latest, keep_latest_per_group
from refine.base import Refiner

# Applied in order: "RTX 4070 Ti SUPER" -> "RTX 4070S Ti". The memory in a name goes, gpu_memory_gb has it.
VAST_AI_NAME_RULES: list[tuple[str, str]] = [
    (r"(Tesla V100S?)(SXM2|PCIE)\d+GB", "$1"),
    (r"A100(SXM4|PCIE)\d+GB", "A100 $1"),
    (r"A100 \d+GB PCIe", "A100 PCIE"),
    (r" \d+GB", ""),
    (r" Laptop GPU", " laptop"),
    (r"(\d{4}) Ti SUPER", "$1S Ti"),
    (r"(RTX \d{4}) SUPER", "$1S"),
    (r"(GTX \d{4}) SUPER", "$1 S"),
    (r" Ada Generation", "Ada"),
    (r" Blackwell", ""),
    (r" MaxQ Workstation Edition", " Max-Q"),
    (r" Workstation Edition", " WS"),
    (r" Server Edition", " S"),
    (r" SFF Edition", " SFF"),
    (r"Quadro RTX", "Q RTX"),
    (r"(RTX \d{4}) D\b", "$1D"),
]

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


def apply_rules(name: Column, rules: list[tuple[str, str]]) -> Column:
    for pattern, replacement in rules:
        name = F.regexp_replace(name, pattern, replacement)
    return name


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
