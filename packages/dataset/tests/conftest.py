from os import PathLike

import pytest
from aiofiles.pathlib import Path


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
