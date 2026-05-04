"""Test the awscrt-based HTTP/2 streaming client wrapper."""

from __future__ import annotations

from concurrent.futures import Future
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

from polly_streaming import _connection_pool, _http2
from polly_streaming._buffered_stream import BufferableByteStream
from polly_streaming._connection_pool import _ConnectionPool

if TYPE_CHECKING:
    from collections.abc import Callable

_INITIAL_SIGNATURE_HEX = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
_EXPECTED_FRESH_CONNECT_CALLS = 2


class _FakeHeaders:
    """Minimal stand-in for `awscrt.http.HttpHeaders` exposing `.get`."""

    def __init__(self, items: list[tuple[str, str]]) -> None:
        self._items = items

    def get(self, name: str) -> str | None:
        for key, value in self._items:
            if key.lower() == name.lower():
                return value
        return None


class _FakeStream:
    """Fake `HttpClientStream` driven by the test to deliver headers and body."""

    def __init__(
        self,
        on_headers: Callable[..., None],
        on_body: Callable[..., None],
        status_code: int,
        chunks: list[bytes],
    ) -> None:
        self._on_headers = on_headers
        self._on_body = on_body
        self._status_code = status_code
        self._chunks = chunks
        self.completion_future: Future[int] = Future()

    def activate(self) -> None:
        """Invoke headers/body callbacks then resolve completion future."""
        self._on_headers(
            status_code=self._status_code,
            headers=[(":status", str(self._status_code))],
        )
        for chunk in self._chunks:
            self._on_body(chunk=chunk)
        self.completion_future.set_result(self._status_code)


class _FakeConnection:
    """Fake `HttpClientConnection` returning preconfigured streams."""

    def __init__(self, status_code: int, chunks: list[bytes]) -> None:
        self._status_code = status_code
        self._chunks = chunks
        from awscrt import http  # noqa: PLC0415

        self.version = http.HttpVersion.Http2

    def is_open(self) -> bool:
        return True

    def request(
        self,
        request: object,  # noqa: ARG002
        on_headers: Callable[..., None],
        on_body: Callable[..., None],
    ) -> _FakeStream:
        return _FakeStream(on_headers, on_body, self._status_code, self._chunks)

    def close(self) -> None:
        return None


def _make_connection_future(connection: _FakeConnection) -> Future[_FakeConnection]:
    fut: Future[_FakeConnection] = Future()
    fut.set_result(connection)
    return fut


def _make_signed_future(*, signature_hex: str = _INITIAL_SIGNATURE_HEX) -> Future[Any]:
    fut: Future[Any] = Future()
    signed_request = MagicMock()
    auth_value = (
        "AWS4-HMAC-SHA256 "
        "Credential=AKIA.../20260501/us-west-2/polly/aws4_request, "
        "SignedHeaders=host;x-amz-date, "
        f"Signature={signature_hex}"
    )
    signed_request.headers = _FakeHeaders([("authorization", auth_value)])
    fut.set_result(signed_request)
    return fut


@pytest.mark.asyncio
async def test_open_stream_returns_handle_with_response_chunks() -> None:
    """`open_stream` returns a handle whose `response_chunks` yields each delivered chunk."""
    chunks = [b"first-chunk", b"second-chunk"]
    connection = _FakeConnection(status_code=200, chunks=chunks)

    with (
        patch.object(
            _connection_pool.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        handle = await _http2.open_stream(
            url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
            method="POST",
            headers={"x-amzn-Engine": "generative"},
            region="us-west-2",
            service="polly",
            use_pool=False,
        )
        received = [chunk async for chunk in handle.response_chunks]

    assert received == chunks


@pytest.mark.asyncio
async def test_open_stream_exposes_writable_body_channel() -> None:
    """`open_stream` returns a `BufferableByteStream` body the caller can append to."""
    connection = _FakeConnection(status_code=200, chunks=[])

    with (
        patch.object(
            _connection_pool.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        handle = await _http2.open_stream(
            url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
            method="POST",
            headers={"x-amzn-Engine": "generative"},
            region="us-west-2",
            service="polly",
            use_pool=False,
        )

    assert isinstance(handle.body, BufferableByteStream)
    written = handle.body.write(b"signed-event-bytes")
    assert written == len(b"signed-event-bytes")


@pytest.mark.asyncio
async def test_open_stream_extracts_initial_signature_from_authorization() -> None:
    """`initial_signature` is the 32 raw bytes parsed from the `Signature=...` field."""
    connection = _FakeConnection(status_code=200, chunks=[])

    with (
        patch.object(
            _connection_pool.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        handle = await _http2.open_stream(
            url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
            method="POST",
            headers={"x-amzn-Engine": "generative"},
            region="us-west-2",
            service="polly",
            use_pool=False,
        )

    assert handle.initial_signature == bytes.fromhex(_INITIAL_SIGNATURE_HEX)


@pytest.mark.asyncio
async def test_open_stream_raises_on_non_2xx() -> None:
    """`open_stream` raises RuntimeError when the response status is not 2xx."""
    connection = _FakeConnection(status_code=400, chunks=[b"error-body"])

    with (
        patch.object(
            _connection_pool.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
        pytest.raises(RuntimeError, match="400"),
    ):
        await _http2.open_stream(
            url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
            method="POST",
            headers={"x-amzn-Engine": "generative"},
            region="us-west-2",
            service="polly",
            use_pool=False,
        )


@pytest.mark.asyncio
async def test_open_stream_raises_when_authorization_lacks_signature_field() -> None:
    """If SigV4 signing produces a malformed Authorization header, `open_stream` raises."""
    connection = _FakeConnection(status_code=200, chunks=[])

    bad_signed: Future[Any] = Future()
    bad_signed_request = MagicMock()
    bad_signed_request.headers = _FakeHeaders(
        [("authorization", "AWS4-HMAC-SHA256 ...no-signature...")]
    )
    bad_signed.set_result(bad_signed_request)

    with (
        patch.object(
            _connection_pool.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=bad_signed),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
        pytest.raises(RuntimeError, match="Signature="),
    ):
        await _http2.open_stream(
            url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
            method="POST",
            headers={"x-amzn-Engine": "generative"},
            region="us-west-2",
            service="polly",
            use_pool=False,
        )


@pytest.mark.asyncio
async def test_open_stream_with_pool_reuses_connection_across_calls() -> None:
    """`open_stream(use_pool=True)` reuses the same connection on a second call."""
    connection = _FakeConnection(status_code=200, chunks=[])
    pool = _ConnectionPool(max_size=4)
    connect_calls = 0

    async def fake_connect(*_args: Any, **_kwargs: Any) -> _FakeConnection:
        nonlocal connect_calls
        connect_calls += 1
        return connection

    def fresh_signed(*_args: Any, **_kwargs: Any) -> Future[Any]:
        return _make_signed_future()

    with (
        patch.object(_http2, "get_default_pool", return_value=pool),
        patch.object(pool, "_ensure_resources", return_value=(MagicMock(), MagicMock())),
        patch.object(_connection_pool, "_connect", side_effect=fake_connect),
        patch.object(_http2, "aws_sign_request", side_effect=fresh_signed),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        for _ in range(2):
            handle = await _http2.open_stream(
                url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
                method="POST",
                headers={"x-amzn-Engine": "generative"},
                region="us-west-2",
                service="polly",
                use_pool=True,
            )
            async for _chunk in handle.response_chunks:
                pass

    assert connect_calls == 1


@pytest.mark.asyncio
async def test_open_stream_without_pool_opens_fresh_connection_each_call() -> None:
    """`open_stream(use_pool=False)` opens a new connection on every call."""
    connection = _FakeConnection(status_code=200, chunks=[])
    new_calls = 0

    def fake_new(*_args: Any, **_kwargs: Any) -> Future[_FakeConnection]:
        nonlocal new_calls
        new_calls += 1
        return _make_connection_future(connection)

    def fresh_signed(*_args: Any, **_kwargs: Any) -> Future[Any]:
        return _make_signed_future()

    with (
        patch.object(_connection_pool.HttpClientConnection, "new", side_effect=fake_new),
        patch.object(_http2, "aws_sign_request", side_effect=fresh_signed),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        for _ in range(2):
            handle = await _http2.open_stream(
                url="https://polly.us-west-2.amazonaws.com/v1/synthesisStream",
                method="POST",
                headers={"x-amzn-Engine": "generative"},
                region="us-west-2",
                service="polly",
                use_pool=False,
            )
            async for _chunk in handle.response_chunks:
                pass

    assert new_calls == _EXPECTED_FRESH_CONNECT_CALLS
