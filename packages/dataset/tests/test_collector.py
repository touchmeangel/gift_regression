import asyncio
import gzip
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, Mock, create_autospec

import pytest
from aiofiles.pathlib import Path
from gift_dataset.providers.portals.client import PortalsAPI, ResponseParsingError
from gift_dataset.raw_store import RawStore
from gift_dataset.s3 import S3Store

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
    async_path: Path, monkeypatch: pytest.MonkeyPatch, s3: S3Store, client: Mock
) -> None:
    from gift_dataset.collector import collect_once

    send = AsyncMock(
        return_value={"collections": [], "floor_changes": {}, "volume_changes": {}}
    )
    store = RawStore(async_path, "portals")
    async with PortalsAPI() as portals:
        monkeypatch.setattr(portals, "_send", send)
        before = datetime.now(UTC)
        cursor = await collect_once(portals, store, None)
        assert before <= cursor <= datetime.now(UTC)
    send.assert_awaited_once()
    (snapshot,) = [item async for item in async_path.rglob("*.json.gz")]
    snapshot_data = json.loads(gzip.decompress(await snapshot.read_bytes()))
    assert snapshot_data["payload"]["collections"] == []
    assert await store.sync_pending(s3) == (1, 0)
    client.upload_file.assert_awaited_once_with(
        str(snapshot), "bucket", "raw/" + snapshot.relative_to(async_path).as_posix()
    )
    assert not await snapshot.exists()


async def test_paging_stops_on_overlap_boundary(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset.collector import OVERLAP, collect_actions

    send = AsyncMock(
        side_effect=[
            {"actions": [action(30), action(90)]},
            {"actions": [action(-1), action(-int(OVERLAP.total_seconds()))]},
        ]
    )
    store = RawStore(async_path, "portals")
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(client, store, LAST, page_size=2) == (
            LAST + timedelta(seconds=90),
            4,
        )
    assert [entry.args[1] for entry in send.await_args_list] == [
        {"offset": offset, "limit": 2, "action_types": "buy,sell"} for offset in (0, 2)
    ]
    snapshots = sorted([item async for item in async_path.rglob("*.json.gz")])
    assert len(snapshots) == 2
    snapshot_data = json.loads(gzip.decompress(await snapshots[0].read_bytes()))
    assert snapshot_data["payload"]["actions"][0]["amount"] == "2.50"


async def test_empty_page_keeps_cursor(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset.collector import collect_actions

    send = AsyncMock(return_value={"actions": []})
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(client, RawStore(async_path, "portals"), LAST) == (
            LAST,
            0,
        )
    send.assert_awaited_once()
    assert not [item async for item in async_path.iterdir()]


async def test_old_page_cannot_rewind_cursor(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset.collector import collect_actions

    async with PortalsAPI() as client:
        monkeypatch.setattr(
            client, "_send", AsyncMock(return_value={"actions": [action(-120)]})
        )
        assert await collect_actions(client, RawStore(async_path, "portals"), LAST) == (
            LAST,
            1,
        )


async def test_page_cap_warns_about_gap(
    async_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from gift_dataset.collector import collect_actions

    send = AsyncMock(return_value={"actions": [action(1)]})
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        assert await collect_actions(
            client, RawStore(async_path, "portals"), LAST, max_pages=1
        ) == (LAST + timedelta(seconds=1), 1)
    send.assert_awaited_once()
    assert "gap" in caplog.text


async def test_invalid_page_never_enters_upload_queue(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset.collector import collect_actions

    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", AsyncMock(return_value={"actions": [{}]}))
        with pytest.raises(ResponseParsingError):
            await collect_actions(client, RawStore(async_path, "portals"), LAST)
    assert not [item async for item in async_path.iterdir()]


@pytest.fixture
def run_once(
    collector_env: None, monkeypatch: pytest.MonkeyPatch, async_path: Path
) -> AsyncMock:
    """Isolate credentials, local paths and network clients for loop tests."""
    from gift_dataset import collector, config

    monkeypatch.setattr(config, "RAW_DIR", async_path)
    monkeypatch.setattr(config, "ensure_dirs", AsyncMock())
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
    from gift_dataset import collector, config

    monkeypatch.setattr(config, "S3_BUCKET", bucket)
    factory = MagicMock()
    monkeypatch.setattr(collector, "S3Store", factory)
    sync = AsyncMock(return_value=(1, 0))
    monkeypatch.setattr(RawStore, "sync_pending", sync)
    assert await collector.collect(once=True, interval=60) == 0
    run_once.assert_awaited_once()
    if bucket:
        factory.assert_called_once()
        context = factory.return_value
        sync.assert_awaited_once_with(context.__aenter__.return_value)
        context.__aexit__.assert_awaited_once()
    else:
        factory.assert_not_called()
        sync.assert_not_awaited()


async def test_single_cycle_reports_collection_failure(run_once: AsyncMock) -> None:
    from gift_dataset.collector import collect

    run_once.side_effect = OSError("disk full")
    assert await collect(once=True, interval=60) == 1
    run_once.assert_awaited_once()


async def test_poll_failure_budget_resets_after_success(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import collector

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
    from gift_dataset import auth_ui

    client = Mock(is_connected=True)
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    client.export_session_string = AsyncMock(return_value=invalid)
    save = AsyncMock()
    monkeypatch.setattr(auth_ui, "make_client", Mock(return_value=client))
    monkeypatch.setattr(auth_ui, "_login", AsyncMock())
    monkeypatch.setattr(auth_ui, "_save_session", save)
    with pytest.raises(auth_ui.AuthError):
        await auth_ui._interactive_login()
    client.disconnect.assert_awaited_once()
    save.assert_not_awaited()


async def test_flood_wait_retries_before_finishing_once(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import collector
    from pyrogram.errors import FloodWait

    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    run_once.side_effect = [FloodWait(2), LAST]
    assert await collector.collect(once=True, interval=60) == 0
    sleep.assert_awaited_once_with(3)
    assert run_once.await_count == 2


async def test_upload_does_not_block_or_duplicate_across_polls(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import collector, config

    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    storage = MagicMock()
    monkeypatch.setattr(collector, "S3Store", storage)
    monkeypatch.setattr(collector, "MAX_CONSECUTIVE_FAILURES", 1)
    monkeypatch.setattr("gift_dataset.collector.random.uniform", lambda a, b: 0.0)
    started = asyncio.Event()
    release = asyncio.Event()
    completed = asyncio.Event()

    async def slow_upload(uploader: S3Store) -> tuple[int, int]:
        started.set()
        await release.wait()
        completed.set()
        return 1, 0

    sync = AsyncMock(side_effect=slow_upload)
    monkeypatch.setattr(RawStore, "sync_pending", sync)

    async def poll(
        client: object, store: RawStore, last_seen: datetime | None
    ) -> datetime:
        if run_once.await_count == 2:
            await started.wait()
            assert not completed.is_set()
        if run_once.await_count == 3:
            release.set()
            raise OSError("stop polling")
        return LAST

    run_once.side_effect = poll
    async with asyncio.timeout(3):
        assert await collector.collect(once=False, interval=0) == 1
    sync.assert_awaited_once()
    assert completed.is_set()
    storage.return_value.__aexit__.assert_awaited_once()


async def test_cancelled_cycle_stops_upload_before_closing_client(
    run_once: AsyncMock, monkeypatch: pytest.MonkeyPatch, async_path: Path
) -> None:
    from gift_dataset import collector, config

    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    factory = MagicMock()
    monkeypatch.setattr(collector, "S3Store", factory)
    path = async_path / "retry.json.gz"
    await path.write_bytes(b"pending")
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def upload(path: Path, key: str) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    async def close(*exc_details: object) -> None:
        assert stopped.is_set()

    context = factory.return_value
    context.__aexit__.side_effect = close
    uploader = create_autospec(S3Store, instance=True, spec_set=True)
    uploader.upload.side_effect = upload
    context.__aenter__.return_value = uploader
    async with asyncio.timeout(3):
        job = asyncio.create_task(collector.collect(once=False, interval=60))
        await started.wait()
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
    assert stopped.is_set()
    uploader.upload.assert_awaited_once()
    context.__aexit__.assert_awaited_once()
    assert await path.read_bytes() == b"pending"


async def test_session_round_trip_uses_private_file(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import auth_ui, config

    path = async_path / "sessions" / "test.session"
    monkeypatch.setattr(config, "SESSION_PATH", path)
    assert await auth_ui.load_session() is None
    await auth_ui._save_session("sample")
    assert await auth_ui.load_session() == "sample"
    assert (await path.stat()).st_mode & 0o077 == 0
    assert await auth_ui.logout()
    assert not await path.exists()
