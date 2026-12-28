from collections.abc import Mapping
from unittest.mock import AsyncMock

import pytest
from gifts_collect.providers.portals.client import (
    AuthenticationError,
    PortalsAPI,
    RateLimitError,
    ServerError,
)


@pytest.mark.asyncio
async def test_collections_without_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    client = PortalsAPI()
    calls: dict[str, object] = {}

    async def fake_send(
        url: str, params: Mapping[str, str | int | float], token: str | None
    ) -> dict[str, object]:
        calls["token"] = token
        calls["params"] = params
        return {
            "collections": [],
            "floor_changes": {},
            "volume_changes": {},
        }

    monkeypatch.setattr(client, "_send", fake_send)

    async with client:
        result = await client.collections()

    assert result.collections == []
    assert calls["token"] is None
    assert calls["params"] == {
        "offset": 0,
        "limit": 150,
        "favorites_only": "false",
    }


@pytest.mark.asyncio
async def test_rate_limit_retries_identical_query_with_capped_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = AsyncMock()
    monkeypatch.setattr("gifts_collect.providers.portals.client.asyncio.sleep", sleep)
    send = AsyncMock(
        side_effect=[
            RateLimitError(429, "busy", retry_after=30),
            {"actions": []},
        ]
    )
    async with PortalsAPI(max_retries=1, retry_max=2) as client:
        monkeypatch.setattr(client, "_send", send)
        result = await client.actions(offset=20)
    assert result.actions == []
    sleep.assert_awaited_once_with(2)
    first, retry = send.await_args_list
    assert first == retry
    assert first.args[1] == {"offset": 20, "limit": 20}


@pytest.mark.asyncio
async def test_retry_budget_stops_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    sleep = AsyncMock()
    monkeypatch.setattr("gifts_collect.providers.portals.client.asyncio.sleep", sleep)
    send = AsyncMock(side_effect=RateLimitError(429, "busy", retry_after=1))
    async with PortalsAPI(max_retries=1) as client:
        monkeypatch.setattr(client, "_send", send)
        with pytest.raises(RateLimitError):
            await client.actions()
    assert send.await_count == 2
    sleep.assert_awaited_once_with(1)


@pytest.mark.asyncio
async def test_expired_auth_refreshes_once_then_caches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = AsyncMock(side_effect=["expired", "valid"])
    send = AsyncMock(
        side_effect=[
            AuthenticationError(401, "expired"),
            {"actions": []},
            {"actions": []},
        ]
    )
    async with PortalsAPI(auth_provider=provider) as client:
        monkeypatch.setattr(client, "_send", send)
        await client.actions()
        await client.actions()
    assert provider.await_count == 2
    assert [entry.args[2] for entry in send.await_args_list] == [
        "expired",
        "valid",
        "valid",
    ]


@pytest.mark.asyncio
async def test_unauthenticated_request_does_not_retry_401(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    send = AsyncMock(side_effect=AuthenticationError(401, "unauthorized"))
    async with PortalsAPI() as client:
        monkeypatch.setattr(client, "_send", send)
        with pytest.raises(AuthenticationError):
            await client.collections()
    send.assert_awaited_once()


@pytest.mark.parametrize(("header", "expected"), [("2.5", 2.5), ("invalid", None)])
def test_retry_after_header(header: str, expected: float | None) -> None:
    with pytest.raises(RateLimitError) as error:
        PortalsAPI.raise_for_error(429, {"message": "busy"}, {"Retry-After": header})
    assert error.value.retry_after == expected


def test_server_error_retains_payload() -> None:
    payload = {"detail": "upstream unavailable"}
    with pytest.raises(ServerError) as error:
        PortalsAPI.raise_for_error(503, payload)
    assert error.value.status == 503
    assert error.value.payload == payload
