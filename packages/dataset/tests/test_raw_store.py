import asyncio
import gzip
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from aiofiles.pathlib import Path
from gift_dataset.atomic import atomic_output
from gift_dataset.raw_store import RawStore

STAMP = datetime(2026, 12, 31, 23, 59, 59, 987654, tzinfo=UTC)


async def test_snapshot_round_trip(async_path: Path) -> None:
    store = RawStore(async_path, "portals")
    path = await store.write("actions", {"items": ["darček", None, True, 0]}, STAMP)
    assert (
        path
        == async_path
        / "portals/actions/date=2026-12-31/20261231T235959_987654Z.json.gz"
    )
    snapshot_data = json.loads(gzip.decompress(await path.read_bytes()))
    assert snapshot_data == {
        "schema_version": 1,
        "source": "portals",
        "endpoint": "actions",
        "fetched_at": STAMP.isoformat(),
        "payload": {"items": ["darček", None, True, 0]},
    }
    assert [item async for item in path.parent.iterdir()] == [path]


async def test_partition_rollover_and_endpoint_isolation(async_path: Path) -> None:
    store = RawStore(async_path, "portals")
    paths = [
        await store.write("actions", [], STAMP),
        await store.write("actions", [], STAMP + timedelta(microseconds=1)),
        await store.write("collections", [], STAMP),
        await store.write("actions", [], STAMP + timedelta(seconds=1)),
    ]
    assert len(set(paths)) == 4
    for path in paths:
        assert await path.is_file()
    assert paths[-1].parent.name == "date=2027-01-01"


async def test_failed_publish_preserves_previous_snapshot(
    async_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = RawStore(async_path, "portals")
    path = await store.write("actions", {"version": 1}, STAMP)
    before = await path.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(
            "gift_dataset.atomic.Path.replace",
            AsyncMock(side_effect=OSError("disk full")),
        )
        with pytest.raises(OSError, match="disk full"):
            await store.write("actions", {"version": 2}, STAMP)
    assert await path.read_bytes() == before
    assert [item async for item in path.parent.iterdir()] == [path]


async def test_cancelled_write_discards_staged_bytes(async_path: Path) -> None:
    path = async_path / "checkpoint.json"
    await path.write_bytes(b'{"checkpoint":"old"}')
    with pytest.raises(asyncio.CancelledError):
        async with atomic_output(path) as staged:
            await staged.write_bytes(b'{"checkpoint":')
            assert await path.read_bytes() == b'{"checkpoint":"old"}'
            raise asyncio.CancelledError
    assert await path.read_bytes() == b'{"checkpoint":"old"}'
    assert [item async for item in async_path.iterdir()] == [path]


async def test_large_snapshot_round_trip(async_path: Path) -> None:
    payload = "Ž" * 150_000
    path = await RawStore(async_path, "portals").write("actions", payload)
    snapshot_data = json.loads(gzip.decompress(await path.read_bytes()))
    assert snapshot_data["payload"] == payload


async def test_pending_files_stay_ordered_across_more_than_one_batch(
    async_path: Path,
) -> None:
    from gift_dataset.raw_store import _pending_files

    for name in ["d", "h", "f", "b", "g", "c", "a", "e"]:
        await (async_path / f"{name}.json.gz").touch()
    await (async_path / "ignore.json.gz.tmp").touch()
    assert [p.name for p in await _pending_files(async_path, 3)] == [
        "a.json.gz",
        "b.json.gz",
        "c.json.gz",
    ]
