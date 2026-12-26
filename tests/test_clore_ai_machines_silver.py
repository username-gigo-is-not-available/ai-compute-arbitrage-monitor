"""Silver for clore_ai_machines: GPU names in Vast.ai's spelling, readable disk names, and only the latest fetch of each day."""

import pytest
from pyspark.sql import functions as F

from refine.sources.clore_ai_machines import decode_disk_names, deduplicate_clore_ai_machines, rename_gpus_as_vast_ai

CLORE_TO_VAST_AI = {
    "RTX 4090": "RTX 4090",
    "RTX 4070 Ti SUPER": "RTX 4070S Ti",
    "RTX 4080 SUPER": "RTX 4080S",
    "GTX 1660 SUPER": "GTX 1660 S",
    "RTX 3070 Laptop GPU": "RTX 3070 laptop",
    "Tesla V100SXM232GB": "Tesla V100",
    "Tesla V100SPCIE32GB": "Tesla V100S",
    "A100SXM480GB": "A100 SXM4",
    "A100 80GB PCIe": "A100 PCIE",
    "GTX 1060 6GB": "GTX 1060",
    "RTX 6000 Ada Generation": "RTX 6000Ada",
    "RTX PRO 6000 Blackwell Workstation Edition": "RTX PRO 6000 WS",
    "RTX PRO 6000 Blackwell MaxQ Workstation Edition": "RTX PRO 6000 Max-Q",
    "RTX PRO 6000 Blackwell Server Edition": "RTX PRO 6000 S",
    "RTX PRO 4000 Blackwell SFF Edition": "RTX PRO 4000 SFF",
    "RTX PRO 5000 72GB Blackwell": "RTX PRO 5000",
    "Quadro RTX 8000": "Q RTX 8000",
    "RTX 4090 D": "RTX 4090D",
}


@pytest.fixture(scope="module")
def renamed(spark) -> dict[str, str]:
    names = F.array(*[F.lit(name) for name in CLORE_TO_VAST_AI])
    row = rename_gpus_as_vast_ai(spark.range(1).select(names.alias("gpu_model_names"))).collect()[0]
    return dict(zip(CLORE_TO_VAST_AI, row["gpu_model_names"], strict=True))


@pytest.mark.parametrize("clore, vast_ai", CLORE_TO_VAST_AI.items())
def test_a_gpu_gets_vast_ais_name(renamed, clore, vast_ai):
    assert renamed[clore] == vast_ai


DISK_NAMES = {
    "KINGSTONx20SA400S37240G 176.568GB": "KINGSTON SA400S37240G 176.568GB",
    "ADATAx20SU650x20x20x 111.5GB": "ADATA SU650 111.5GB",
    "120GBx20SSDx20x20x20 100.2GB": "120GB SSD 100.2GB",
    "LITEONITx20LMT-32L3Mx2 12.437GB": "LITEONIT LMT-32L3M 12.437GB",
    "HS-SSD-WAVEx28Sx29x20 47.9963GB": "HS-SSD-WAVE(S) 47.9963GB",
    "IND-S3MPx2f120Gx20x20 72.5198GB": "IND-S3MP/120G 72.5198GB",
    "PNY CS3040 1TB SSD 809.496GB": "PNY CS3040 1TB SSD 809.496GB",
    "1609.5368GB": "1609.5368GB",
}


def test_disk_names_are_decoded(spark):
    columns = [F.lit(name).alias("disk_model_name_and_space") for name in DISK_NAMES]
    decoded = [decode_disk_names(spark.range(1).select(column)).collect()[0][0] for column in columns]
    assert decoded == list(DISK_NAMES.values())


def test_a_second_fetch_of_the_day_replaces_the_first(spark):
    fetches = spark.sql(
        "SELECT machine_id, CAST(snap AS TIMESTAMP) AS snapshot_at, CAST(fetched AS TIMESTAMP) AS ingested_at "
        "FROM VALUES (1, '2026-12-22', '2026-12-22 00:30:00'), (2, '2026-12-22', '2026-12-22 00:30:00'), "
        "(1, '2026-12-22', '2026-12-22 12:30:00'), (3, '2026-12-23', '2026-12-23 00:30:00') "
        "AS t(machine_id, snap, fetched)"
    )

    rows = {(r["machine_id"], str(r["ingested_at"])) for r in deduplicate_clore_ai_machines(fetches).collect()}

    assert rows == {(1, "2026-12-22 12:30:00"), (3, "2026-12-23 00:30:00")}
