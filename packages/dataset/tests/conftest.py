from collections.abc import AsyncIterator
from os import PathLike
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import pytest_asyncio
from aiofiles.pathlib import Path
from gift_dataset.s3 import S3Store


@pytest.fixture
def collector_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Import the collector without loading local credentials."""
    monkeypatch.setenv("GIFTS_COLLECT_API_ID", "1")
    monkeypatch.setenv("GIFTS_COLLECT_API_HASH", "test")
    monkeypatch.setattr("dotenv.load_dotenv", lambda: False)


@pytest.fixture
def async_path(tmp_path: PathLike[str]) -> Path:
    """Adapt pytest's native temporary directory at the fixture boundary."""
    return Path(tmp_path)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Mock:
    sdk = Mock(
        list_objects_v2=AsyncMock(), upload_file=AsyncMock(), download_file=AsyncMock()
    )
    context = MagicMock()
    context.__aenter__.return_value = sdk
    session = Mock()
    session.client.return_value = context
    monkeypatch.setattr("gift_dataset.s3.aioboto3.Session", Mock(return_value=session))
    return sdk


@pytest_asyncio.fixture
async def s3(client: Mock) -> AsyncIterator[S3Store]:
    async with S3Store("bucket", "/raw/") as store:
        yield store
