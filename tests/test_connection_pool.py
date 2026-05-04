"""Test the HTTP/2 connection pool."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

from polly_streaming import _connection_pool
from polly_streaming._connection_pool import _ConnectionPool

if TYPE_CHECKING:
    from collections.abc import Iterator


def _open_connection_mock() -> MagicMock:
    """Return a mock connection whose `is_open()` returns True."""
    connection = MagicMock()
    connection.is_open.return_value = True
    return connection


@pytest.fixture
def pool() -> Iterator[_ConnectionPool]:
    """Build a `_ConnectionPool` whose awscrt resource init is a no-op."""
    instance = _ConnectionPool(max_size=4)
    with patch.object(instance, "_ensure_resources", return_value=(MagicMock(), MagicMock())):
        yield instance


@pytest.mark.asyncio
async def test_get_connection_returns_cached_connection_when_open(
    pool: _ConnectionPool,
) -> None:
    """A second call with the same key returns the same cached connection."""
    connection = _open_connection_mock()

    async def fake_connect(*_args: Any, **_kwargs: Any) -> MagicMock:
        return connection

    with patch.object(_connection_pool, "_connect", side_effect=fake_connect):
        first = await pool.get_connection(host="x.com", port=443)
        second = await pool.get_connection(host="x.com", port=443)

    assert first is second is connection


@pytest.mark.asyncio
async def test_get_connection_opens_new_when_cached_is_closed(
    pool: _ConnectionPool,
) -> None:
    """A stale (`is_open()` is False) cached connection is dropped and replaced."""
    stale = MagicMock()
    stale.is_open.return_value = False
    fresh = _open_connection_mock()

    queue = [stale, fresh]

    async def fake_connect(*_args: Any, **_kwargs: Any) -> MagicMock:
        return queue.pop(0)

    with patch.object(_connection_pool, "_connect", side_effect=fake_connect):
        first = await pool.get_connection(host="x.com", port=443)
        second = await pool.get_connection(host="x.com", port=443)

    assert first is stale
    assert second is fresh
    stale.close.assert_called_once()


@pytest.mark.asyncio
async def test_get_connection_evicts_lru_entry_when_max_size_exceeded() -> None:
    """When max_size is reached, the least recently used entry is closed and evicted."""
    instance = _ConnectionPool(max_size=2)
    with patch.object(instance, "_ensure_resources", return_value=(MagicMock(), MagicMock())):
        conns = [_open_connection_mock() for _ in range(3)]
        queue = list(conns)

        async def fake_connect(*_args: Any, **_kwargs: Any) -> MagicMock:
            return queue.pop(0)

        with patch.object(_connection_pool, "_connect", side_effect=fake_connect):
            await instance.get_connection(host="a.com", port=443)
            await instance.get_connection(host="b.com", port=443)
            # third distinct key triggers eviction of the oldest, a.com
            await instance.get_connection(host="c.com", port=443)

    conns[0].close.assert_called_once()
    conns[1].close.assert_not_called()
    conns[2].close.assert_not_called()


@pytest.mark.asyncio
async def test_close_all_closes_every_cached_connection(pool: _ConnectionPool) -> None:
    """`close_all()` closes every cached connection and clears the pool."""
    conns = [_open_connection_mock() for _ in range(2)]
    queue = list(conns)

    async def fake_connect(*_args: Any, **_kwargs: Any) -> MagicMock:
        return queue.pop(0)

    with patch.object(_connection_pool, "_connect", side_effect=fake_connect):
        await pool.get_connection(host="a.com", port=443)
        await pool.get_connection(host="b.com", port=443)
        await pool.close_all()

    for conn in conns:
        conn.close.assert_called_once()


@pytest.mark.asyncio
async def test_concurrent_get_connection_for_same_key_results_in_single_connect(
    pool: _ConnectionPool,
) -> None:
    """Two concurrent calls for the same key share the underlying connect call."""
    connection = _open_connection_mock()
    call_count = 0

    async def slow_connect(*_args: Any, **_kwargs: Any) -> MagicMock:
        nonlocal call_count
        call_count += 1
        await asyncio.sleep(0)  # yield, allowing the second caller to start
        return connection

    with patch.object(_connection_pool, "_connect", side_effect=slow_connect):
        results = await asyncio.gather(
            pool.get_connection(host="x.com", port=443),
            pool.get_connection(host="x.com", port=443),
        )

    assert call_count == 1
    assert results[0] is results[1] is connection


@pytest.mark.asyncio
async def test_concurrent_get_connection_for_different_keys_runs_in_parallel(
    pool: _ConnectionPool,
) -> None:
    """Concurrent calls for different keys do not block each other."""
    conn_a = _open_connection_mock()
    conn_b = _open_connection_mock()
    a_can_finish = asyncio.Event()

    async def fake_connect(host: str, _port: int, **_kwargs: Any) -> MagicMock:
        if host == "a.com":
            # a waits for b to signal so a parallel-execution test fails
            # if the pool serialises across distinct keys
            await a_can_finish.wait()
            return conn_a
        a_can_finish.set()
        return conn_b

    with patch.object(_connection_pool, "_connect", side_effect=fake_connect):
        results = await asyncio.gather(
            pool.get_connection(host="a.com", port=443),
            pool.get_connection(host="b.com", port=443),
        )

    assert results == [conn_a, conn_b]


def test_get_default_pool_returns_singleton(monkeypatch: pytest.MonkeyPatch) -> None:
    """`get_default_pool()` returns the same instance across repeated calls."""
    monkeypatch.setattr(_connection_pool, "_default_pool", None)
    first = _connection_pool.get_default_pool()
    second = _connection_pool.get_default_pool()
    assert first is second
