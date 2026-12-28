import asyncio
import gzip
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from gifts_collect.providers.portals.client import PortalsAPI, ResponseParsingError
from gifts_collect.raw_store import RawStore
from gifts_collect.s3 import S3Store

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("collector_env")]
LAST = datetime(2026, 12, 28, 10, tzinfo=UTC)


def action(seconds: int) -> dict[str, object]:
    return {
        "nft": {
            "id": "00000000-0000-0000-0000-000000000001",
            "collection_id": "00000000-0000-0000-0000-000000000002",
            "name": "Test",
            "external_collection_number": 1,
            "status": "active",
            "has_animation": False,
            "attributes": [],
            "emoji_id": "1",
            "is_owned": False,
            "floor_price": "1.25",
            "is_crafted": False,
        },
        "type": "buy",
        "amount": "2.50",
        "created_at": (LAST + timedelta(seconds=seconds)).isoformat(),
    }


async def test_first_poll_to_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect.collector import collect_once

    send = AsyncMock(
        return_value={"collections": [], "floor_changes": {}, "volume_changes": {}}
    )
    store = RawStore(tmp_path, "portals")
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        before = datetime.now(UTC)
        cursor = await collect_once(client, store, None)
        assert before <= cursor <= datetime.now(UTC)
    send.assert_awaited_once()
    (snapshot,) = tmp_path.rglob("*.json.gz")
    with gzip.open(snapshot, "rt") as stream:
        assert json.load(stream)["payload"]["collections"] == []
    sdk = Mock()
    monkeypatch.setattr("gifts_collect.s3.boto3.client", Mock(return_value=sdk))
    uploader = S3Store("bucket", "raw")
    assert store.sync_pending(uploader) == (1, 0)
    sdk.upload_file.assert_called_once_with(
        str(snapshot), "bucket", "raw/" + snapshot.relative_to(tmp_path).as_posix()
    )
    assert not snapshot.exists()


async def test_paging_stops_on_overlap_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect.collector import OVERLAP, collect_actions

    send = AsyncMock(
        side_effect=[
            {"actions": [action(30), action(90)]},
            {"actions": [action(-1), action(-int(OVERLAP.total_seconds()))]},
        ]
    )
    store = RawStore(tmp_path, "portals")
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(client, store, LAST, page_size=2) == (
            LAST + timedelta(seconds=90),
            4,
        )
    assert [entry.args[1] for entry in send.await_args_list] == [
        {"offset": offset, "limit": 2, "action_types": "buy,sell"} for offset in (0, 2)
    ]
    snapshots = sorted(tmp_path.rglob("*.json.gz"))
    assert len(snapshots) == 2
    with gzip.open(snapshots[0], "rt") as stream:
        assert json.load(stream)["payload"]["actions"][0]["amount"] == "2.50"


async def test_empty_page_keeps_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect.collector import collect_actions

    send = AsyncMock(return_value={"actions": []})
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(client, RawStore(tmp_path, "portals"), LAST) == (
            LAST,
            0,
        )
    send.assert_awaited_once()
    assert not list(tmp_path.iterdir())


async def test_old_page_cannot_rewind_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect.collector import collect_actions

    async with PortalsAPI() as client:
        monkeypatch.setattr(
            client, "_send", AsyncMock(return_value={"actions": [action(-120)]})
        )
        assert await collect_actions(client, RawStore(tmp_path, "portals"), LAST) == (
            LAST,
            1,
        )


async def test_page_cap_warns_about_gap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from gifts_collect.collector import collect_actions

    send = AsyncMock(return_value={"actions": [action(1)]})
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(
            client, RawStore(tmp_path, "portals"), LAST, max_pages=1
        ) == (LAST + timedelta(seconds=1), 1)
    send.assert_awaited_once()
    assert "gap" in caplog.text


async def test_invalid_page_never_enters_upload_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect.collector import collect_actions

    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", AsyncMock(return_value={"actions": [{}]}))
        with pytest.raises(ResponseParsingError):
            await collect_actions(client, RawStore(tmp_path, "portals"), LAST)
    assert not list(tmp_path.iterdir())


@pytest.fixture
def run_once(
    collector_env: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> AsyncMock:
    """Isolate credentials, local paths and network clients for loop tests."""
    from gifts_collect import collector, config

    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "ensure_dirs", Mock())
    monkeypatch.setattr(config, "S3_BUCKET", None)
    monkeypatch.setattr(collector, "require_session", AsyncMock(return_value="session"))
    monkeypatch.setattr(collector, "telegram_provider", Mock())
    monkeypatch.setattr(collector, "PortalsAPI", MagicMock())
    poll = AsyncMock(return_value=LAST)
    monkeypatch.setattr(collector, "collect_once", poll)
    return poll


@pytest.mark.parametrize("bucket", [None, "test-bucket"])
async def test_single_cycle_syncs_only_when_configured(
    run_once: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    bucket: str | None,
) -> None:
    from gifts_collect import collector, config

    monkeypatch.setattr(config, "S3_BUCKET", bucket)
    factory = Mock()
    monkeypatch.setattr(collector, "S3Store", factory)
    sync = Mock(return_value=(1, 0))
    monkeypatch.setattr(RawStore, "sync_pending", sync)
    assert await collector.collect(once=True, interval=60) == 0
    run_once.assert_awaited_once()
    if bucket:
        sync.assert_called_once_with(factory.return_value)
    else:
        factory.assert_not_called()
        sync.assert_not_called()


async def test_single_cycle_reports_collection_failure(run_once: AsyncMock) -> None:
    from gifts_collect.collector import collect

    run_once.side_effect = OSError("disk full")
    assert await collect(once=True, interval=60) == 1
    run_once.assert_awaited_once()


async def test_poll_failure_budget_resets_after_success(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect import collector

    monkeypatch.setattr(collector, "MAX_CONSECUTIVE_FAILURES", 2)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    failure = OSError("offline")
    run_once.side_effect = [failure, LAST, failure, failure]
    assert await collector.collect(once=False, interval=60) == 1
    assert [entry.args[2] for entry in run_once.await_args_list] == [
        None,
        None,
        LAST,
        LAST,
    ]
    assert sleep.await_count == 3


@pytest.mark.parametrize("invalid", [None, "", 123])
async def test_invalid_session_is_never_saved(
    monkeypatch: pytest.MonkeyPatch, invalid: object
) -> None:
    from gifts_collect import auth_ui

    client = Mock(is_connected=True)
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    client.export_session_string = AsyncMock(return_value=invalid)
    save = Mock()
    monkeypatch.setattr(auth_ui, "make_client", Mock(return_value=client))
    monkeypatch.setattr(auth_ui, "_login", AsyncMock())
    monkeypatch.setattr(auth_ui, "_save_session", save)
    with pytest.raises(auth_ui.AuthError):
        await auth_ui._interactive_login()
    client.disconnect.assert_awaited_once()
    save.assert_not_called()


async def test_flood_wait_retries_before_finishing_once(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gifts_collect import collector
    from pyrogram.errors import FloodWait

    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    run_once.side_effect = [FloodWait(2), LAST]
    assert await collector.collect(once=True, interval=60) == 0
    sleep.assert_awaited_once_with(3)
    assert run_once.await_count == 2
