"""CloreAIMachinesIngestor turns one marketplace response into one Bronze row per machine."""

import copy
from datetime import UTC, datetime
from unittest import mock

import pytest
from fakes import FakeResponse, build_ingestor

from common.enums import DatasetName, DatasetType
from config.apis.clore_ai import CloreAIConfig
from ingest.sources.clore_ai_machines import CloreAIMachinesIngestor

# A real listing (2026-12-22), without the fields we don't read
MACHINE = {
    "id": 127838,
    "owner": 6508,
    "mrl": 72,
    "price": {
        "on_demand": {"bitcoin": 0.00041718, "CLORE-Blockchain": 10495.45, "USD-Blockchain": 19},
        "spot": {"bitcoin": 0.00041718, "CLORE-Blockchain": 10495.45, "USD-Blockchain": 19},
        "usd": {"on_demand_btc": 18.938598751009742, "on_demand_clore": 18.985304528981, "on_demand_usd": 19},
    },
    "rented": False,
    "specs": {
        "mb": "H12D-8D",
        "cpu": "AMD EPYC 7K62 48-Core Processor",
        "cpus": "48/96",
        "ram": 128,
        "disk": "PNY CS3040 1TB SSD 809.496GB",
        "disk_speed": 1807.67,
        "gpuram": 24,
        "net": {"cc": "DE", "down": 59.6, "up": 28.13},
        "pcie_rev": 4,
        "pcie_width": 16,
        "pl": [450, 450],
        "stock_pl": [450, 450],
    },
    "partial_gpu_rental": {"total_gpus": 2, "available_gpus": 1, "free_indices": [0]},
    "reliability": 0.3549,
    "rating": {"avg": 0, "cnt": 0},
    "gpu_array": ["RTX 4090", "RTX 4090"],
    "cuda_version": "13.2",
}


def _market(*machines: dict, code: int = 0) -> mock.Mock:
    return mock.Mock(return_value=FakeResponse(json_data={"servers": list(machines), "my_servers": [], "code": code}))


def _ingestor(send: mock.Mock) -> CloreAIMachinesIngestor:
    config = CloreAIConfig(enabled=True, base_url="https://clore.test/v1")
    return build_ingestor(CloreAIMachinesIngestor, DatasetName.CLORE_AI_MACHINES, DatasetType.SOURCES, config, send)


def test_run_appends_one_row_per_machine_as_clore_reports_it(bronze):
    send = _market(MACHINE)

    [row] = bronze(_ingestor(send)).to_pylist()

    assert send.call_args.args == ("https://clore.test/v1/marketplace",)
    assert row["machine_id"] == 127838
    assert row["on_demand_price_usd_per_day"] == 19
    assert row["on_demand_price_btc_in_usd_per_day"] == 18.938598751009742
    assert row["gpu_model_names"] == ["RTX 4090", "RTX 4090"]
    assert row["gpu_power_limits_watts"] == [450, 450]
    assert row["number_of_available_gpus"] == 1
    assert row["country_code"] == "DE"
    assert row["snapshot_at"] == datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def test_a_machine_rented_only_whole_has_no_available_gpu_count(bronze):
    [row] = bronze(_ingestor(_market({**MACHINE, "partial_gpu_rental": False, "rented": True}))).to_pylist()

    assert row["number_of_available_gpus"] is None
    assert row["rented_flag"] is True


def test_a_currency_the_host_does_not_accept_is_null(bronze):
    usd_only = copy.deepcopy(MACHINE)
    usd_only["price"] = {
        "on_demand": {"USD-Blockchain": 19},
        "spot": {"USD-Blockchain": 15},
        "usd": {"on_demand_btc": None, "on_demand_clore": None, "on_demand_usd": 19},
    }

    [row] = bronze(_ingestor(_market(usd_only))).to_pylist()

    assert row["on_demand_price_btc_per_day"] is None
    assert row["on_demand_price_clore_in_usd_per_day"] is None
    assert row["spot_price_usd_per_day"] == 15


def test_a_broken_machine_is_skipped_and_the_rest_is_kept(bronze):
    without_specs = {k: v for k, v in MACHINE.items() if k != "specs"}

    rows = bronze(_ingestor(_market({**without_specs, "id": 1}, MACHINE)))

    assert rows["machine_id"].to_pylist() == [127838]


def test_an_error_code_fails_the_run(bronze):
    with pytest.raises(RuntimeError, match="code 5"):
        bronze(_ingestor(_market(MACHINE, code=5)))


def test_a_second_run_on_the_same_day_sends_no_request(bronze):
    bronze(_ingestor(_market(MACHINE)))
    second = _market(MACHINE)

    rows = bronze(_ingestor(second))

    second.assert_not_called()
    assert rows.num_rows == 1
