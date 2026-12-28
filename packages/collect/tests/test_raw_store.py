import gzip
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from gifts_collect.raw_store import RawStore

STAMP = datetime(2026, 12, 31, 23, 59, 59, 987654, tzinfo=UTC)


def test_snapshot_round_trip(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "portals")
    path = store.write("actions", {"items": ["darček", None, True, 0]}, STAMP)
    assert (
        path
        == tmp_path / "portals/actions/date=2026-12-31/20261231T235959_987654Z.json.gz"
    )
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        assert json.load(stream) == {
            "schema_version": 1,
            "source": "portals",
            "endpoint": "actions",
            "fetched_at": STAMP.isoformat(),
            "payload": {"items": ["darček", None, True, 0]},
        }
    assert list(path.parent.iterdir()) == [path]


def test_partition_rollover_and_endpoint_isolation(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "portals")
    paths = [
        store.write("actions", [], STAMP),
        store.write("actions", [], STAMP + timedelta(microseconds=1)),
        store.write("collections", [], STAMP),
        store.write("actions", [], STAMP + timedelta(seconds=1)),
    ]
    assert len(set(paths)) == 4
    assert all(path.is_file() for path in paths)
    assert paths[-1].parent.name == "date=2027-01-01"


def test_failed_publish_preserves_previous_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = RawStore(tmp_path, "portals")
    path = store.write("actions", {"version": 1}, STAMP)
    before = path.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(
            "gifts_collect.raw_store.os.replace", Mock(side_effect=OSError("disk full"))
        )
        with pytest.raises(OSError, match="disk full"):
            store.write("actions", {"version": 2}, STAMP)
    assert path.read_bytes() == before
    assert list(path.parent.iterdir()) == [path]
