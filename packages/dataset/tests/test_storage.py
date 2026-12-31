import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call

import pytest
from aiobotocore.stub import AioStubber
from aiofiles.pathlib import Path
from botocore.exceptions import ClientError, EndpointConnectionError
from gift_dataset.raw_store import RawStore
from gift_dataset.s3 import S3Error, S3Store

SOURCE = Path("portals/actions")
PREFIX = "raw/portals/actions/"


@pytest.fixture
def batch_dir(async_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr("dotenv.load_dotenv", lambda: False)
    from gift_dataset import config

    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    monkeypatch.setattr(config, "S3_PREFIX", "raw")
    monkeypatch.setattr(config, "DOWNLOAD_BATCH_DIR", async_path)
    return async_path


async def test_resume_after_interrupted_page(client: Mock, batch_dir: Path) -> None:
    from gift_dataset.parser import parse

    first = {"Key": PREFIX + "date=1/a.json.gz", "Size": 3}
    second = {"Key": PREFIX + "date=2/a.json.gz", "Size": 3}
    third = {"Key": PREFIX + "date=2/b.json.gz", "Size": 3}
    page = {"Contents": [second, third], "IsTruncated": False}
    client.list_objects_v2.side_effect = [
        {"Contents": [first], "IsTruncated": True, "NextContinuationToken": "next"},
        page,
        page,
    ]

    async def download(bucket: str, key: str, filename: str) -> None:
        await Path(filename).write_bytes(b"abc")
        if key == third["Key"] and client.download_file.call_count == 3:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    client.download_file.side_effect = download
    await parse(50)
    progress = batch_dir / "checkpoint.json"
    assert json.loads(await progress.read_text())["checkpoint"] == "next"
    with pytest.raises(S3Error):
        await parse(50)
    assert json.loads(await progress.read_text())["checkpoint"] == "next"
    assert [item async for item in (batch_dir / "date=2").iterdir()] == [
        batch_dir / "date=2/a.json.gz"
    ]

    await parse(50)
    assert not await progress.exists()
    assert len([item async for item in batch_dir.rglob("*.json.gz")]) == 3
    assert client.download_file.call_count == 4
    args: dict[str, object] = {"Bucket": "bucket", "Prefix": PREFIX, "MaxKeys": 50}
    retry = call(**args, ContinuationToken="next")
    assert client.list_objects_v2.call_args_list == [call(**args), retry, retry]


async def test_listing_failure_and_empty_final_page(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    s3.prefix = ""
    client.list_objects_v2.side_effect = [
        ClientError({"Error": {"Code": "SlowDown"}}, "ListObjectsV2"),
        {"IsTruncated": False},
    ]
    with pytest.raises(S3Error):
        await s3.download_batch(SOURCE, async_path, 50)
    assert not [item async for item in async_path.iterdir()]
    assert await s3.download_batch(SOURCE, async_path, 50) is None
    assert client.list_objects_v2.call_args.kwargs["Prefix"] == "portals/actions/"
    client.download_file.assert_not_awaited()


async def test_sync_retains_failed_uploads_and_removes_successes(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    store = RawStore(async_path, "portals")
    stamp = datetime(2026, 12, 20, tzinfo=UTC)
    paths = [
        await store.write("actions", {"n": i}, stamp.replace(second=i))
        for i in range(5)
    ]

    failure = ClientError({"Error": {"Code": "SlowDown"}}, "PutObject")
    client.upload_file.side_effect = [failure, None, failure, failure]
    assert await store.sync_pending(s3) == (1, 3)
    assert [await p.exists() for p in paths] == [True, False, True, True, True]
    assert client.upload_file.call_args_list[0] == call(
        str(paths[0]), "bucket", f"raw/{paths[0].relative_to(async_path).as_posix()}"
    )
    client.upload_file.side_effect = None
    assert await store.sync_pending(s3, max_files=1) == (1, 0)
    assert not await paths[0].exists()
    assert await paths[2].exists()


@pytest.mark.parametrize("limit", [-1, 0, 1001])
async def test_bad_batch_size(
    s3: S3Store, client: Mock, async_path: Path, limit: int
) -> None:
    with pytest.raises(ValueError):
        await s3.download_batch(SOURCE, async_path, limit)
    client.list_objects_v2.assert_not_awaited()


@pytest.mark.parametrize("source", [Path("/absolute"), Path("portals/../other")])
async def test_bad_source(
    s3: S3Store, client: Mock, async_path: Path, source: Path
) -> None:
    with pytest.raises(ValueError):
        await s3.download_batch(source, async_path, 50)
    client.list_objects_v2.assert_not_awaited()


@pytest.mark.parametrize(
    "key",
    [
        "raw/other/x.json.gz",
        PREFIX + "../x.json.gz",
        PREFIX + "/x.json.gz",
        PREFIX + "a/./x.json.gz",
        PREFIX + "a//x.json.gz",
    ],
)
async def test_reject_unsafe_keys(
    s3: S3Store, client: Mock, async_path: Path, key: str
) -> None:
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": key, "Size": 1}],
    }
    with pytest.raises(ValueError):
        await s3.download_batch(SOURCE, async_path, 50)
    client.download_file.assert_not_awaited()
    assert not [item async for item in async_path.iterdir()]


async def test_symlink_escaping_destination(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    dest = async_path / "cache"
    await dest.mkdir()
    await (dest / "link").symlink_to(async_path, target_is_directory=True)
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": PREFIX + "link/x.json.gz", "Size": 1}],
    }
    with pytest.raises(ValueError):
        await s3.download_batch(SOURCE, dest, 50)
    client.download_file.assert_not_awaited()


async def test_short_download_preserves_old_file_until_retry(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    path = async_path / "x.json.gz"
    await path.write_bytes(b"old")
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": PREFIX + path.name, "Size": 4}],
    }
    chunks = iter([b"x", b"good"])

    async def download(bucket: str, key: str, filename: str) -> None:
        await Path(filename).write_bytes(next(chunks))

    client.download_file.side_effect = download
    with pytest.raises(S3Error, match="mismatch"):
        await s3.download_batch(SOURCE, async_path, 50)
    assert await path.read_bytes() == b"old"
    assert [item async for item in async_path.iterdir()] == [path]
    assert await s3.download_batch(SOURCE, async_path, 50) is None
    assert await path.read_bytes() == b"good"


@pytest.mark.parametrize(
    "state",
    [
        "null",
        "{",
        "{}",
        '{"checkpoint":123}',
        '{"checkpoint":null}',
        '{"checkpoint":""}',
    ],
)
async def test_invalid_checkpoint_is_preserved(
    client: Mock, batch_dir: Path, state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import config
    from gift_dataset.parser import parse

    progress = batch_dir / "checkpoint.json"
    await progress.write_text(state)
    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    monkeypatch.setattr(config, "S3_PREFIX", "raw")
    monkeypatch.setattr(config, "DOWNLOAD_BATCH_DIR", batch_dir)
    with pytest.raises(ValueError):
        await parse(50)
    client.list_objects_v2.assert_not_awaited()
    assert await progress.read_text() == state


@pytest.mark.parametrize("token", [None, "", "previous"])
async def test_truncated_page_must_advance(
    client: Mock, batch_dir: Path, token: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import config
    from gift_dataset.parser import parse

    page: dict[str, object] = {"IsTruncated": True}
    if token is not None:
        page["NextContinuationToken"] = token
    client.list_objects_v2.side_effect = [
        {"IsTruncated": True, "NextContinuationToken": "previous"},
        page,
    ]
    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    monkeypatch.setattr(config, "S3_PREFIX", "raw")
    monkeypatch.setattr(config, "DOWNLOAD_BATCH_DIR", batch_dir)
    await parse(50)
    progress = batch_dir / "checkpoint.json"
    before = await progress.read_bytes()
    with pytest.raises(S3Error):
        await parse(50)
    assert await progress.read_bytes() == before


async def test_checkpoint_replace_failure_is_retryable(
    client: Mock, batch_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import config
    from gift_dataset.parser import parse

    client.list_objects_v2.side_effect = [
        {"IsTruncated": True, "NextContinuationToken": "resume"},
        {"IsTruncated": True, "NextContinuationToken": "next"},
        {"IsTruncated": False},
    ]
    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    monkeypatch.setattr(config, "S3_PREFIX", "raw")
    monkeypatch.setattr(config, "DOWNLOAD_BATCH_DIR", batch_dir)
    await parse(50)
    progress = batch_dir / "checkpoint.json"
    before = await progress.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(
            "gift_dataset.atomic.Path.replace",
            AsyncMock(side_effect=OSError("disk full")),
        )
        with pytest.raises(OSError, match="disk full"):
            await parse(50)
    assert [item async for item in batch_dir.iterdir()] == [progress]
    assert await progress.read_bytes() == before
    await parse(50)
    assert not await progress.exists()
    assert client.list_objects_v2.call_args.kwargs["ContinuationToken"] == "resume"


async def test_real_sdk_listing_contract(async_path: Path) -> None:
    async with S3Store(
        "test-bucket",
        "raw",
        access_key_id="test",
        secret_access_key="test",
        region="us-east-1",
    ) as store:
        with AioStubber(store.client) as stub:
            stub.add_response(
                "list_objects_v2",
                {
                    "IsTruncated": True,
                    "NextContinuationToken": "a+b/==",
                    "Contents": [{"Key": PREFIX + "readme.txt", "Size": 5}],
                },
                {"Bucket": "test-bucket", "Prefix": PREFIX, "MaxKeys": 1},
            )
            stub.add_response(
                "list_objects_v2",
                {"IsTruncated": False},
                {
                    "Bucket": "test-bucket",
                    "Prefix": PREFIX,
                    "MaxKeys": 1000,
                    "ContinuationToken": "a+b/==",
                },
            )
            token = await store.download_batch(SOURCE, async_path, 1)
            assert token == "a+b/=="
            assert await store.download_batch(SOURCE, async_path, 1000, token) is None
            stub.assert_no_pending_responses()
    assert not [item async for item in async_path.iterdir()]


async def test_upload_preserves_original_sdk_error(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    failure = EndpointConnectionError(endpoint_url="https://example.invalid")
    client.upload_file.side_effect = failure
    with pytest.raises(S3Error) as raised:
        await s3.upload(async_path / "file.json.gz", "raw/file.json.gz")
    assert raised.value.__cause__ is failure


@pytest.mark.parametrize("limit", [0, -1])
async def test_disabled_sync_keeps_queue(
    s3: S3Store, client: Mock, async_path: Path, limit: int
) -> None:
    store = RawStore(async_path, "portals")
    path = async_path / "file.json.gz"
    await path.write_bytes(b"pending")
    assert await store.sync_pending(s3, limit) == (0, 0)
    assert await path.read_bytes() == b"pending"
    client.upload_file.assert_not_awaited()


async def test_sync_ignores_partial_files_and_can_run_twice(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    store = RawStore(async_path, "portals")
    for name in ["progress.json", "x.json.gz.tmp", "other.gz"]:
        await (async_path / name).touch()
    await (async_path / "done.json.gz").touch()
    assert await store.sync_pending(s3) == (1, 0)
    assert await store.sync_pending(s3) == (0, 0)
    client.upload_file.assert_awaited_once_with(
        str(async_path / "done.json.gz"), "bucket", "raw/done.json.gz"
    )
    assert len([item async for item in async_path.iterdir()]) == 3


async def test_incomplete_listing_cannot_mark_done(
    s3: S3Store, client: Mock, async_path: Path
) -> None:
    client.list_objects_v2.return_value = {}
    with pytest.raises(S3Error, match="IsTruncated"):
        await s3.download_batch(SOURCE, async_path, 50)
    assert not [item async for item in async_path.iterdir()]


def test_parse_cli_without_telegram(
    client: Mock, batch_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset import start

    monkeypatch.delenv("GIFTS_COLLECT_API_ID", raising=False)
    monkeypatch.delenv("GIFTS_COLLECT_API_HASH", raising=False)
    monkeypatch.setattr("sys.argv", ["gift-dataset", "parse"])
    monkeypatch.setattr(
        "gift_dataset.main.check_writable",
        Mock(side_effect=AssertionError("Touched session directory")),
    )
    client.list_objects_v2.return_value = {
        "IsTruncated": True,
        "NextContinuationToken": "next",
    }
    start()
    client.list_objects_v2.assert_awaited_once_with(
        Bucket="bucket", Prefix=PREFIX, MaxKeys=10
    )
    assert json.loads(asyncio.run((batch_dir / "checkpoint.json").read_text())) == {
        "checkpoint": "next"
    }


def test_parse_cli_missing_bucket(
    client: Mock,
    batch_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from gift_dataset import start

    monkeypatch.setattr("gift_dataset.config.S3_BUCKET", None)
    monkeypatch.setattr("sys.argv", ["gift-dataset", "parse"])
    with pytest.raises(SystemExit) as error:
        start()
    assert error.value.code == 1
    assert "S3_BUCKET" in caplog.text
    client.list_objects_v2.assert_not_awaited()
    assert not asyncio.run((batch_dir / "checkpoint.json").exists())
