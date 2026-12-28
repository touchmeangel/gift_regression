import pytest


@pytest.fixture
def collector_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Import the collector without loading local credentials."""
    monkeypatch.setenv("GIFTS_COLLECT_API_ID", "1")
    monkeypatch.setenv("GIFTS_COLLECT_API_HASH", "test")
    monkeypatch.setattr("dotenv.load_dotenv", lambda: False)
