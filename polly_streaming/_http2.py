"""HTTP/2 streaming client wrapping the AWS Common Runtime (`awscrt`).

Opens an HTTP/2 connection (ALPN-negotiated), SigV4-signs the request via the
awscrt signer, sends a complete request body upfront, and yields response body
chunks as an async iterator. Used by Polly bidirectional streaming, where the
request body is the full event-stream sequence and the response is a streamed
event-stream of audio chunks.

Pattern inspired by amazon-transcribe (Apache 2.0): in particular the
callback-to-async-generator wrapper around the awscrt HTTP stream, and the
bootstrap/TLS/connect dance.
"""

# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false, reportUnknownParameterType=false
# pyright: reportMissingParameterType=false, reportUnknownLambdaType=false
# pyright: reportAttributeAccessIssue=false, reportArgumentType=false
# pyright: reportUnnecessaryComparison=false
# Rationale: awscrt ships no type stubs and its inline annotations are
# incomplete (e.g. `new_connection_options()` is annotated as returning the
# wrong type, `HttpClientStream` attributes are not exposed). Suppressing the
# resulting noise is scoped to this module only; the public surface
# (`stream_request`) remains fully typed.
from __future__ import annotations

import asyncio
from concurrent.futures import Future
from io import BytesIO
from threading import Lock
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from awscrt import http, io
from awscrt.auth import (
    AwsCredentialsProvider,
    AwsSignatureType,
    AwsSignedBodyHeaderType,
    AwsSignedBodyValue,
    AwsSigningAlgorithm,
    AwsSigningConfig,
    aws_sign_request,
)
from awscrt.http import HttpClientConnection, HttpHeaders, HttpRequest

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

_HTTPS_PORT = 443
_HTTP_OK_MIN = 200
_HTTP_OK_MAX = 300


class _ResponseCollector:
    """Bridge awscrt's callback-driven stream into an async generator.

    Headers/body callbacks fire from the awscrt I/O thread; we hand chunks to
    the asyncio loop via `concurrent.futures.Future` + `asyncio.wrap_future`.
    """

    def __init__(self) -> None:
        self._status_future: Future[int] = Future()
        self._chunk_futures: list[Future[bytes]] = []
        self._received_chunks: list[bytes] = []
        self._lock = Lock()
        self._stream: object = None

    def attach(self, stream: object) -> None:
        """Bind the stream and arrange the completion callback."""
        self._stream = stream
        stream.completion_future.add_done_callback(self._on_complete)
        stream.activate()

    def on_headers(self, status_code: int, headers, **_kwargs: object) -> None:  # noqa: ANN001
        """`awscrt` headers callback. `headers` is unused; kept for signature."""
        del headers
        if not self._status_future.done():
            self._status_future.set_result(status_code)

    def on_body(self, chunk: bytes, **_kwargs: object) -> None:
        """`awscrt` body callback. Hand the chunk to a waiter or buffer it."""
        with self._lock:
            if self._chunk_futures:
                self._chunk_futures.pop(0).set_result(chunk)
            else:
                self._received_chunks.append(chunk)

    def _on_complete(self, _completion_future: object) -> None:
        """Resolve any waiter with empty bytes to signal end-of-stream."""
        with self._lock:
            for fut in self._chunk_futures:
                if not fut.done():
                    fut.set_result(b"")
            self._chunk_futures.clear()

    async def status_code(self) -> int:
        """Await the HTTP response status code."""
        return await asyncio.wrap_future(self._status_future)

    async def next_chunk(self) -> bytes:
        """Await the next body chunk; returns empty bytes once the stream ends."""
        with self._lock:
            if self._received_chunks:
                return self._received_chunks.pop(0)
            stream = self._stream
            if stream is not None and stream.completion_future.done():
                return b""
            future: Future[bytes] = Future()
            self._chunk_futures.append(future)
        return await asyncio.wrap_future(future)


def _path_from_url(url: str) -> tuple[str, str, int]:
    """Extract `(host, path_with_query, port)` from `url`. Raises on malformed."""
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname:
        msg = f"Only HTTPS URLs with a hostname are supported: {url!r}"
        raise RuntimeError(msg)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    port = parsed.port or _HTTPS_PORT
    return parsed.hostname, path, port


async def _open_connection(host: str, port: int) -> object:
    """Open an HTTP/2 connection to `host:port` with ALPN negotiation."""
    elg = io.EventLoopGroup(1)
    resolver = io.DefaultHostResolver(elg)
    bootstrap = io.ClientBootstrap(elg, resolver)

    tls_options = io.TlsContextOptions()
    tls_ctx = io.ClientTlsContext(tls_options)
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


async def _sign(request: HttpRequest, region: str, service: str) -> HttpRequest:
    """SigV4-sign `request`. Returns the signed request (signing is in-place)."""
    credentials_provider = AwsCredentialsProvider.new_default_chain()
    config = AwsSigningConfig(
        algorithm=AwsSigningAlgorithm.V4,
        signature_type=AwsSignatureType.HTTP_REQUEST_HEADERS,
        credentials_provider=credentials_provider,
        region=region,
        service=service,
        signed_body_value=AwsSignedBodyValue.EMPTY_SHA256,
        signed_body_header_type=AwsSignedBodyHeaderType.NONE,
    )
    return await asyncio.wrap_future(aws_sign_request(request, config))


async def stream_request(  # noqa: PLR0913
    *,
    url: str,
    method: str,
    headers: dict[str, str],
    body: bytes,
    region: str,
    service: str,
) -> AsyncIterator[bytes]:
    """Open HTTP/2, SigV4-sign, send `body`, and yield response body chunks.

    Args:
        url: Full HTTPS URL of the streaming endpoint.
        method: HTTP method, normally ``"POST"``.
        headers: Initial headers; SigV4 headers are added by this function.
        body: Complete request body bytes (already event-stream encoded).
        region: AWS region for SigV4.
        service: AWS service name for SigV4 (e.g. ``"polly"``).

    Yields:
        Response body chunks in arrival order.

    Raises:
        RuntimeError: if the connection cannot be opened, HTTP/2 cannot be
            negotiated, or the response status is not in the 2xx range.
    """
    host, path, port = _path_from_url(url)
    connection = await _open_connection(host, port)

    initial_headers = [(":authority", host), *headers.items()]
    request = HttpRequest(
        method=method,
        path=path,
        headers=HttpHeaders(initial_headers),
        body_stream=BytesIO(body),
    )
    signed_request = await _sign(request, region=region, service=service)

    collector = _ResponseCollector()
    stream = connection.request(signed_request, collector.on_headers, collector.on_body)
    collector.attach(stream)

    status = await collector.status_code()
    if not (_HTTP_OK_MIN <= status < _HTTP_OK_MAX):
        msg = f"Streaming request failed with status {status}"
        raise RuntimeError(msg)

    while True:
        chunk = await collector.next_chunk()
        if not chunk:
            return
        yield chunk
