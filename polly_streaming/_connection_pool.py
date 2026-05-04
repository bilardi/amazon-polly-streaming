"""HTTP/2 connection pool for `polly-streaming`.

Eliminates the TLS handshake, ALPN h2 negotiation, and HTTP/2 SETTINGS
exchange between subsequent calls to the same Polly endpoint. The pool is
keyed on ``(host, port)``: a cached ``HttpClientConnection`` is returned if
still open, otherwise a new one is opened (recovering from server-side idle
timeouts and network blips). The underlying AWS Common Runtime resources
(event loop group, host resolver, client bootstrap, TLS context) are shared
across all entries and allocated lazily on the first connect.

Pattern inspired by the AWS-maintained ``amazon-transcribe-streaming-sdk``
(``AwsCrtHttpSessionManager._connections`` in
``amazon_transcribe/httpsession.py``).
"""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false, reportUnknownParameterType=false
# pyright: reportAttributeAccessIssue=false, reportArgumentType=false
# pyright: reportUnnecessaryComparison=false
# Rationale: awscrt ships no type stubs and its inline annotations are
# incomplete; suppressions are scoped to this module.
from __future__ import annotations

import asyncio
from collections import OrderedDict

from awscrt import http, io
from awscrt.http import HttpClientConnection

_DEFAULT_MAX_SIZE = 4


async def _connect(
    host: str,
    port: int,
    *,
    bootstrap: io.ClientBootstrap,
    tls_ctx: io.ClientTlsContext,
) -> HttpClientConnection:
    """Open an HTTP/2 connection to ``host:port`` using the provided awscrt resources.

    The bootstrap (event loop group + DNS resolver) and TLS context are
    intended to be shared across multiple connections. Only the
    per-connection TLS connection options carrying SNI server name and ALPN
    list are built here.

    Args:
        host: Hostname to connect to.
        port: TCP port (typically ``443``).
        bootstrap: Pre-built ``ClientBootstrap`` used as I/O backbone.
        tls_ctx: Pre-built ``ClientTlsContext`` from which per-connection
            options are spawned.

    Returns:
        An open ``HttpClientConnection`` with HTTP/2 negotiated.

    Raises:
        RuntimeError: if the connection cannot be opened or HTTP/2 cannot be
            negotiated.
    """
    tls_conn_options = tls_ctx.new_connection_options()
    tls_conn_options.set_server_name(host)
    tls_conn_options.set_alpn_list(["h2"])
    connect_future = HttpClientConnection.new(
        host_name=host,
        port=port,
        bootstrap=bootstrap,
        socket_options=io.SocketOptions(),
        tls_connection_options=tls_conn_options,
    )
    connection = await asyncio.wrap_future(connect_future)
    if not connection.is_open():
        msg = f"Could not open connection to {host}:{port}"
        raise RuntimeError(msg)
    if connection.version is not http.HttpVersion.Http2:
        connection.close()
        msg = f"HTTP/2 could not be negotiated: got {connection.version!r}"
        raise RuntimeError(msg)
    return connection


class _ConnectionPool:
    """Bounded LRU pool of HTTP/2 connections keyed on ``(host, port)``.

    The pool caches up to ``max_size`` open connections. ``get_connection``
    returns the cached entry for a key if it is still open; otherwise it
    opens a fresh one and inserts it, evicting the least recently used
    entry when the cap is exceeded. Concurrent ``get_connection`` calls for
    the same key are serialised via a per-key ``asyncio.Lock`` so at most
    one underlying connect runs per key at any time, while different keys
    proceed in parallel.

    The underlying awscrt resources (event loop group, host resolver,
    client bootstrap, TLS context) are shared across every cached
    connection and allocated lazily on the first connect.
    """

    def __init__(self, *, max_size: int = _DEFAULT_MAX_SIZE) -> None:
        self._max_size = max_size
        self._connections: OrderedDict[tuple[str, int], HttpClientConnection] = OrderedDict()
        self._key_locks: dict[tuple[str, int], asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()
        self._bootstrap: io.ClientBootstrap | None = None
        self._tls_ctx: io.ClientTlsContext | None = None
        # Hold refs to event loop group and resolver so they are not GC'd
        # while the bootstrap is alive.
        self._elg: io.EventLoopGroup | None = None
        self._resolver: io.DefaultHostResolver | None = None

    def _ensure_resources(self) -> tuple[io.ClientBootstrap, io.ClientTlsContext]:
        """Lazily build the shared awscrt resources on first use."""
        if self._bootstrap is None or self._tls_ctx is None:
            elg = io.EventLoopGroup(1)
            resolver = io.DefaultHostResolver(elg)
            self._elg = elg
            self._resolver = resolver
            self._bootstrap = io.ClientBootstrap(elg, resolver)
            self._tls_ctx = io.ClientTlsContext(io.TlsContextOptions())
        return self._bootstrap, self._tls_ctx

    async def _key_lock(self, key: tuple[str, int]) -> asyncio.Lock:
        """Return the asyncio Lock for ``key``, creating it on first use."""
        async with self._global_lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = asyncio.Lock()
                self._key_locks[key] = lock
            return lock

    async def get_connection(self, *, host: str, port: int) -> HttpClientConnection:
        """Return a cached open connection for ``(host, port)``, or open one.

        Args:
            host: Hostname.
            port: TCP port.

        Returns:
            An open ``HttpClientConnection`` ready to accept new HTTP/2
            streams via ``connection.request(...)``.

        Raises:
            RuntimeError: if no cached connection is open and a fresh one
                cannot be opened.
        """
        key = (host, port)
        lock = await self._key_lock(key)
        async with lock:
            existing = self._connections.get(key)
            if existing is not None and existing.is_open():
                self._connections.move_to_end(key)
                return existing
            if existing is not None:
                self._connections.pop(key, None)
                existing.close()
            bootstrap, tls_ctx = self._ensure_resources()
            connection = await _connect(host, port, bootstrap=bootstrap, tls_ctx=tls_ctx)
            self._connections[key] = connection
            while len(self._connections) > self._max_size:
                _, evicted = self._connections.popitem(last=False)
                evicted.close()
            return connection

    async def close_all(self) -> None:
        """Close every cached connection and clear the pool."""
        async with self._global_lock:
            for connection in self._connections.values():
                connection.close()
            self._connections.clear()


_default_pool: _ConnectionPool | None = None


def get_default_pool() -> _ConnectionPool:
    """Return the module-level default ``_ConnectionPool``, creating it on first call."""
    global _default_pool  # noqa: PLW0603
    if _default_pool is None:
        _default_pool = _ConnectionPool()
    return _default_pool
