"""The specs ingestors turn GPUArk's and CodeCarbon's lists into Bronze rows, as the sites send them."""

import pytest
from fakes import FakeResponse, build_ingestor

from common.enums import DatasetName, DatasetType
from config.loader import ConfigLoader
from ingest.seeds.cpu_specs import CpuSpecsIngestor
from ingest.seeds.gpu_specs import GpuSpecsIngestor

GPUARK = ConfigLoader().get_gpuark()
CODECARBON = ConfigLoader().get_codecarbon()

GPUS = "id,name,vendor,ram,fp32_performance,tdp\n1,NVIDIA GeForce RTX 4090,nvd,24,82.58,450 W\n2,ASUS TUF RTX 4090,,24,,450 W\n"
CPU_LISTS = {
    CODECARBON.cpu_power_url: "Name,TDP\nAMD EPYC 7742,225\n",
    CODECARBON.intel_cpus_url: "cpu_name,total_cores,tdp\nIntel® Xeon® 6732P Processor,32,350.0\n",
    CODECARBON.amd_desktop_cpus_url: '\ufeff"Name","# of CPU Cores","Default TDP"\n"AMD Ryzen™ 9 9950X","16","170W"\n',
    CODECARBON.amd_server_cpus_url: '\ufeff"Name","# of CPU Cores","Default TDP"\n"AMD EPYC™ 7742","64","225W"\n',
}


def _gpus(text: str) -> GpuSpecsIngestor:
    return build_ingestor(
        GpuSpecsIngestor,
        DatasetName.GPU_SPECS,
        DatasetType.SEEDS,
        GPUARK,
        lambda url, **kwargs: FakeResponse(text=text),
    )


def test_every_gpu_lands_as_the_site_sent_it(bronze):
    rows = bronze(_gpus(GPUS)).to_pylist()
    assert [(r["gpu_model_name"], r["vendor"], r["gpu_memory_gb"], r["tdp"], r["tflops"]) for r in rows] == [
        ("NVIDIA GeForce RTX 4090", "nvd", "24", "450 W", "82.58"),
        ("ASUS TUF RTX 4090", "", "24", "450 W", ""),
    ]


@pytest.mark.parametrize("text", ["", "<html>Down for maintenance</html>\nback soon\n"], ids=["empty", "a web page"])
def test_a_broken_list_fails(bronze, text):
    with pytest.raises((ValueError, KeyError)):
        bronze(_gpus(text))


def test_the_four_cpu_lists_land_in_one_table(bronze):
    ingestor = build_ingestor(
        CpuSpecsIngestor,
        DatasetName.CPU_SPECS,
        DatasetType.SEEDS,
        CODECARBON,
        lambda url, **kwargs: FakeResponse(text=CPU_LISTS[url]),
    )

    rows = bronze(ingestor).to_pylist()

    assert [(r["list_name"], r["cpu_model_name"], r["tdp"], r["number_of_cores"]) for r in rows] == [
        ("cpu_power", "AMD EPYC 7742", "225", None),
        ("intel", "Intel® Xeon® 6732P Processor", "350.0", "32"),
        ("amd_desktop", "AMD Ryzen™ 9 9950X", "170W", "16"),
        ("amd_server", "AMD EPYC™ 7742", "225W", "64"),
    ]
