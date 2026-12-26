"""Silver for the specs lists: GPU names in Vast.ai's spelling, watts as numbers, and the few values the lists lack."""

from types import SimpleNamespace

import pytest
from pyspark.sql import DataFrame

from common.enums import DatasetName
from refine.base import Refiner
from refine.seeds.cpu_specs import CpuSpecsRefiner
from refine.seeds.gpu_specs import GpuSpecsRefiner
from refine.tables import SILVER_TABLES

# GPUArk's name, memory and TDP -> our name and watts
GPUS = {
    ("NVIDIA GeForce RTX 4090", "24", "450 W"): ("RTX 4090", 450.0),
    ("NVIDIA GeForce RTX 4070 Ti SUPER", "16", "285 W"): ("RTX 4070S Ti", 285.0),
    ("NVIDIA GeForce RTX 4090 48 GB", "48", "450 W"): ("RTX 4090", 450.0),
    ("NVIDIA GeForce RTX 3060 Mobile", "6", "80 W"): ("RTX 3060 laptop", 80.0),
    ("NVIDIA GeForce RTX 5090 D V2", "24", "575 W"): ("RTX 5090D v2", 575.0),
    ("NVIDIA RTX 2000 Mobile Ada Generation", "8", "50 W"): ("RTX 2000Ada laptop", 50.0),
    ("NVIDIA RTX PRO 6000 Blackwell", "96", "600 W"): ("RTX PRO 6000 WS", 600.0),
    ("NVIDIA RTX PRO 6000 Blackwell Server", "96", "600 W"): ("RTX PRO 6000 S", 600.0),
    ("NVIDIA A100 PCIe 80 GB", "80", "300 W"): ("A100 PCIE", 300.0),
    ("NVIDIA H100 SXM5 80 GB", "80", "700 W"): ("H100 SXM", 700.0),
    ("NVIDIA Quadro RTX 6000", "24", "260 W"): ("Q RTX 6000", 260.0),
    ("NVIDIA P102-100", "5", "250 W"): ("P102100", 250.0),
    ("NVIDIA Tesla V100 SXM2 16 GB", "16", "250 W"): ("Tesla V100", 250.0),
    ("NVIDIA Tesla V100 SXM2 32 GB", "32", "250 W"): ("Tesla V100", 300.0),
    ("NVIDIA Tesla V100 DGXS 32 GB", "32", "250 W"): ("Tesla V100", 300.0),
    ("NVIDIA B300", "144", "1400 W"): ("B300", 1100.0),
}


def _transform(refiner: type[Refiner], name: DatasetName, bronze: DataFrame) -> list:
    steps = refiner.__dataclass_fields__["transform_steps"].default_factory()
    fake = SimpleNamespace(transform_steps=steps, logger=SimpleNamespace(info=print), silver_table=SILVER_TABLES[name])
    return Refiner.transform(fake, bronze).collect()


def _bronze(spark, columns: str, rows: list[tuple]) -> DataFrame:
    values = ", ".join("(" + ", ".join("NULL" if v is None else f"'{v}'" for v in row) + ")" for row in rows)
    return spark.sql(
        f"SELECT *, timestamp'2026-12-26' AS snapshot_at, timestamp'2026-12-26 01:00:00' AS ingested_at "
        f"FROM VALUES {values} AS t({columns})"
    )


@pytest.fixture(scope="module")
def gpus(spark) -> dict[str, tuple]:
    rows = [(name, "nvd", memory, tdp, "82.58") for name, memory, tdp in GPUS]
    rows += [("ASUS TUF RTX 4090", "", "24", "450 W", ""), ("NVIDIA Rubin", "nvd", "288", "unknown", "")]
    silver = _transform(
        GpuSpecsRefiner,
        DatasetName.GPU_SPECS,
        _bronze(spark, "gpu_model_name, vendor, gpu_memory_gb, tdp, tflops", rows),
    )
    return {row["gpuark_model_name"]: (row["gpu_model_name"], row["tdp_watts"]) for row in silver}


@pytest.mark.parametrize(("gpuark", "ours"), GPUS.items(), ids=lambda v: v[0])
def test_a_gpu_gets_our_name_and_its_watts(gpus, gpuark, ours):
    assert gpus[gpuark[0]] == ours


def test_partner_boards_and_gpus_without_a_tdp_are_left_out(gpus):
    assert len(gpus) == len(GPUS)


def test_tflops_become_a_number_and_may_be_missing(spark):
    rows = [("NVIDIA GeForce RTX 4090", "nvd", "24", "450 W", "82.58"), ("NVIDIA CMP 70HX", "nvd", "8", "220 W", "")]
    silver = _transform(
        GpuSpecsRefiner,
        DatasetName.GPU_SPECS,
        _bronze(spark, "gpu_model_name, vendor, gpu_memory_gb, tdp, tflops", rows),
    )
    assert {row["gpu_model_name"]: row["tflops"] for row in silver} == {"RTX 4090": 82.58, "CMP 70HX": None}


def test_cpus_get_numbers_and_the_cores_no_list_has(spark):
    rows = [
        ("cpu_power", "Intel Xeon E5-2686 v4", "145", None),
        ("intel", "Intel® Xeon® 6732P Processor", "350.0", "32"),
        ("amd_server", "AMD EPYC™ 7742", "225W", "64"),
        ("amd_desktop", "AMD Ryzen™ Z1", "15-30W", "6"),
        ("amd_desktop", "AMD A6", "", "2"),
    ]

    silver = _transform(
        CpuSpecsRefiner, DatasetName.CPU_SPECS, _bronze(spark, "list_name, cpu_model_name, tdp, number_of_cores", rows)
    )

    assert {(r["cpu_model_name"], r["tdp_watts"], r["number_of_cores"]) for r in silver} == {
        ("Intel Xeon E5-2686 v4", 145.0, 18),
        ("Intel Xeon 6732P Processor", 350.0, 32),
        ("AMD EPYC 7742", 225.0, 64),
        ("AMD Ryzen Z1", 15.0, 6),
        ("AMD A6", None, 2),
    }
