from pyspark.sql import Column, functions as F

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


def apply_rules(name: Column, rules: list[tuple[str, str]]) -> Column:
    for pattern, replacement in rules:
        name = F.regexp_replace(name, pattern, replacement)
    return name
