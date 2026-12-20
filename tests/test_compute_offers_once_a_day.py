"""The Vast.ai quota fits one census a day, so a day already in Bronze is not fetched again (ADR-020, ADR-028)."""

from datetime import UTC, datetime, timedelta
from unittest import mock

from fakes import FakeResponse, build_ingestor
from test_compute_offers_census import OFFER, VAST_AI

from common.classes import Snapshot
from common.enums import DatasetName, DatasetType
from ingest.sources.compute_offers import ComputeOffersIngestor

TODAY = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _ingestor(send, snapshot_at: datetime = TODAY) -> ComputeOffersIngestor:
    return build_ingestor(
        ComputeOffersIngestor,
        DatasetName.COMPUTE_OFFERS,
        DatasetType.SOURCES,
        VAST_AI,
        send,
        snapshot=Snapshot(at=snapshot_at),
    )


def _market() -> mock.Mock:
    return mock.Mock(return_value=FakeResponse(json_data={"offers": [OFFER]}))


def test_a_second_run_on_the_same_day_sends_no_request(bronze):
    first, second = _market(), _market()
    bronze(_ingestor(first))
    rows = bronze(_ingestor(second))
    first.assert_called_once()
    second.assert_not_called()
    assert rows.num_rows == 1


def test_an_earlier_census_does_not_block_today(bronze):
    yesterday = _ingestor(_market(), snapshot_at=TODAY - timedelta(days=1))
    with mock.patch.object(Snapshot, "is_backfill", return_value=False):
        bronze(yesterday)
    today = _market()
    rows = bronze(_ingestor(today))
    today.assert_called_once()
    assert sorted(rows["snapshot_at"].to_pylist()) == [TODAY - timedelta(days=1), TODAY]
