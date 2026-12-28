import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock, call

import pytest
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.stub import Stubber
from gift_dataset.raw_store import RawStore
from gift_dataset.s3 import S3Error, S3Store

SOURCE = Path("portals/actions")
PREFIX = "raw/portals/actions/"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    sdk = Mock(spec_set=["list_objects_v2", "upload_file", "download_file"])
    monkeypatch.setattr("gift_dataset.s3.boto3.client", Mock(return_value=sdk))
    return sdk


@pytest.fixture
def s3(client: Mock) -> S3Store:
    return S3Store("bucket", "/raw/")


@pytest.fixture
def batch_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr("dotenv.load_dotenv", lambda: False)
    from gift_dataset import config

    monkeypatch.setattr(config, "S3_BUCKET", "bucket")
    monkeypatch.setattr(config, "S3_PREFIX", "raw")
    monkeypatch.setattr(config, "DOWNLOAD_BATCH_DIR", tmp_path)
    return tmp_path


def test_resume_after_interrupted_page(client: Mock, batch_dir: Path) -> None:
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

    def download(bucket: str, key: str, filename: str) -> None:
        Path(filename).write_bytes(b"abc")
        if key == third["Key"] and client.download_file.call_count == 3:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    client.download_file.side_effect = download
    parse()
    progress = batch_dir / "checkpoint.json"
    assert json.loads(progress.read_text())["checkpoint"] == "next"
    with pytest.raises(S3Error):
        parse()
    assert json.loads(progress.read_text())["checkpoint"] == "next"
    assert list((batch_dir / "date=2").iterdir()) == [batch_dir / "date=2/a.json.gz"]

    parse()
    assert not progress.exists()
    assert len(list(batch_dir.rglob("*.json.gz"))) == 3
    assert client.download_file.call_count == 4
    args: dict[str, object] = {"Bucket": "bucket", "Prefix": PREFIX, "MaxKeys": 50}
    retry = call(**args, ContinuationToken="next")
    assert client.list_objects_v2.call_args_list == [call(**args), retry, retry]


def test_listing_failure_and_empty_final_page(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    s3.prefix = ""
    client.list_objects_v2.side_effect = [
        ClientError({"Error": {"Code": "SlowDown"}}, "ListObjectsV2"),
        {"IsTruncated": False},
    ]
    with pytest.raises(S3Error):
        s3.download_batch(SOURCE, tmp_path, 50)
    assert not list(tmp_path.iterdir())
    assert s3.download_batch(SOURCE, tmp_path, 50) is None
    assert client.list_objects_v2.call_args.kwargs["Prefix"] == "portals/actions/"
    client.download_file.assert_not_called()


def test_sync_retains_failed_uploads_and_removes_successes(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    store = RawStore(tmp_path, "portals")
    stamp = datetime(2026, 12, 20, tzinfo=UTC)
    paths = [
        store.write("actions", {"n": i}, stamp.replace(second=i)) for i in range(5)
    ]

    failure = S3UploadFailedError("upload failed")
    client.upload_file.side_effect = [failure, None, failure, failure]
    assert store.sync_pending(s3) == (1, 3)
    assert [p.exists() for p in paths] == [True, False, True, True, True]
    assert client.upload_file.call_args_list[0] == call(
        str(paths[0]), "bucket", f"raw/{paths[0].relative_to(tmp_path).as_posix()}"
    )
    client.upload_file.side_effect = None
    assert store.sync_pending(s3, max_files=1) == (1, 0)
    assert not paths[0].exists()
    assert paths[2].exists()


@pytest.mark.parametrize("limit", [-1, 0, 1001])
def test_bad_batch_size(s3: S3Store, client: Mock, tmp_path: Path, limit: int) -> None:
    with pytest.raises(ValueError):
        s3.download_batch(SOURCE, tmp_path, limit)
    client.list_objects_v2.assert_not_called()


@pytest.mark.parametrize("source", [Path("/absolute"), Path("portals/../other")])
def test_bad_source(s3: S3Store, client: Mock, tmp_path: Path, source: Path) -> None:
    with pytest.raises(ValueError):
        s3.download_batch(source, tmp_path, 50)
    client.list_objects_v2.assert_not_called()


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
def test_reject_unsafe_keys(
    s3: S3Store, client: Mock, tmp_path: Path, key: str
) -> None:
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": key, "Size": 1}],
    }
    with pytest.raises(ValueError):
        s3.download_batch(SOURCE, tmp_path, 50)
    client.download_file.assert_not_called()
    assert not list(tmp_path.iterdir())


def test_symlink_escaping_destination(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    dest = tmp_path / "cache"
    dest.mkdir()
    (dest / "link").symlink_to(tmp_path, target_is_directory=True)
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": PREFIX + "link/x.json.gz", "Size": 1}],
    }
    with pytest.raises(ValueError):
        s3.download_batch(SOURCE, dest, 50)
    client.download_file.assert_not_called()


def test_short_download_preserves_old_file_until_retry(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    path = tmp_path / "x.json.gz"
    path.write_bytes(b"old")
    client.list_objects_v2.return_value = {
        "IsTruncated": False,
        "Contents": [{"Key": PREFIX + path.name, "Size": 4}],
    }
    chunks = iter([b"x", b"good"])

    def download(bucket: str, key: str, filename: str) -> None:
        Path(filename).write_bytes(next(chunks))

    client.download_file.side_effect = download
    with pytest.raises(S3Error, match="mismatch"):
        s3.download_batch(SOURCE, tmp_path, 50)
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]
    assert s3.download_batch(SOURCE, tmp_path, 50) is None
    assert path.read_bytes() == b"good"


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
def test_invalid_checkpoint_is_preserved(
    client: Mock, batch_dir: Path, state: str
) -> None:
    from gift_dataset.parser import parse

    progress = batch_dir / "checkpoint.json"
    progress.write_text(state)
    with pytest.raises(ValueError):
        parse()
    client.list_objects_v2.assert_not_called()
    assert progress.read_text() == state


@pytest.mark.parametrize("token", [None, "", "previous"])
def test_truncated_page_must_advance(
    client: Mock, batch_dir: Path, token: str | None
) -> None:
    from gift_dataset.parser import parse

    page: dict[str, object] = {"IsTruncated": True}
    if token is not None:
        page["NextContinuationToken"] = token
    client.list_objects_v2.side_effect = [
        {"IsTruncated": True, "NextContinuationToken": "previous"},
        page,
    ]
    parse()
    progress = batch_dir / "checkpoint.json"
    before = progress.read_bytes()
    with pytest.raises(S3Error):
        parse()
    assert progress.read_bytes() == before


def test_checkpoint_replace_failure_is_retryable(
    client: Mock, batch_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gift_dataset.parser import parse

    client.list_objects_v2.side_effect = [
        {"IsTruncated": True, "NextContinuationToken": "resume"},
        {"IsTruncated": True, "NextContinuationToken": "next"},
        {"IsTruncated": False},
    ]
    parse()
    progress = batch_dir / "checkpoint.json"
    before = progress.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", Mock(side_effect=OSError("disk full")))
        with pytest.raises(OSError, match="disk full"):
            parse()
    assert list(batch_dir.iterdir()) == [progress]
    assert progress.read_bytes() == before
    parse()
    assert not progress.exists()
    assert client.list_objects_v2.call_args.kwargs["ContinuationToken"] == "resume"


def test_real_sdk_listing_contract(tmp_path: Path) -> None:
    # Stubber checks the actual botocore operation and request parameters offline.
    store = S3Store(
        "test-bucket",
        "raw",
        access_key_id="test",
        secret_access_key="test",
        region="us-east-1",
    )
    with Stubber(store.client) as stub:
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
        token = store.download_batch(SOURCE, tmp_path, 1)
        assert token == "a+b/=="
        assert store.download_batch(SOURCE, tmp_path, 1000, token) is None
        stub.assert_no_pending_responses()
    assert not list(tmp_path.iterdir())


def test_upload_preserves_original_sdk_error(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    failure = EndpointConnectionError(endpoint_url="https://example.invalid")
    client.upload_file.side_effect = failure
    with pytest.raises(S3Error) as raised:
        s3.upload(tmp_path / "file.json.gz", "raw/file.json.gz")
    assert raised.value.__cause__ is failure


@pytest.mark.parametrize("limit", [0, -1])
def test_disabled_sync_keeps_queue(
    s3: S3Store, client: Mock, tmp_path: Path, limit: int
) -> None:
    store = RawStore(tmp_path, "portals")
    path = tmp_path / "file.json.gz"
    path.write_bytes(b"pending")
    assert store.sync_pending(s3, limit) == (0, 0)
    assert path.read_bytes() == b"pending"
    client.upload_file.assert_not_called()


def test_sync_ignores_partial_files_and_can_run_twice(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    store = RawStore(tmp_path, "portals")
    for name in ["progress.json", "x.json.gz.tmp", "other.gz"]:
        (tmp_path / name).touch()
    (tmp_path / "done.json.gz").touch()
    assert store.sync_pending(s3) == (1, 0)
    assert store.sync_pending(s3) == (0, 0)
    client.upload_file.assert_called_once_with(
        str(tmp_path / "done.json.gz"), "bucket", "raw/done.json.gz"
    )
    assert len(list(tmp_path.iterdir())) == 3


def test_incomplete_listing_cannot_mark_done(
    s3: S3Store, client: Mock, tmp_path: Path
) -> None:
    client.list_objects_v2.return_value = {}
    with pytest.raises(S3Error, match="IsTruncated"):
        s3.download_batch(SOURCE, tmp_path, 50)
    assert not list(tmp_path.iterdir())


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
    client.list_objects_v2.assert_called_once_with(
        Bucket="bucket", Prefix=PREFIX, MaxKeys=50
    )
    assert json.loads((batch_dir / "checkpoint.json").read_text()) == {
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
    client.list_objects_v2.assert_not_called()
    assert not list(batch_dir.iterdir())
