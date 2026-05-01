"""Test the awscrt-based HTTP/2 streaming client wrapper."""

from __future__ import annotations

from concurrent.futures import Future
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

from polly_streaming import _http2

if TYPE_CHECKING:
    from collections.abc import Callable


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
        # Match attribute lookups in the implementation.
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


def _make_signed_future() -> Future[Any]:
    fut: Future[Any] = Future()
    signed_request = MagicMock()
    signed_request.headers = [("authorization", "AWS4-HMAC-SHA256 ...")]
    fut.set_result(signed_request)
    return fut


@pytest.mark.asyncio
async def test_stream_request_yields_response_chunks() -> None:
    """`stream_request` yields each body chunk delivered by the connection."""
    chunks = [b"first-chunk", b"second-chunk"]
    connection = _FakeConnection(status_code=200, chunks=chunks)

    with (
        patch.object(
            _http2.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        received = [
            chunk
            async for chunk in _http2.stream_request(
                url="https://polly.eu-west-1.amazonaws.com/v1/speech-streams",
                method="POST",
                headers={"Content-Type": "application/vnd.amazon.eventstream"},
                body=b"request-body",
                region="eu-west-1",
                service="polly",
            )
        ]

    assert received == chunks


@pytest.mark.asyncio
async def test_stream_request_raises_on_non_2xx() -> None:
    """`stream_request` raises RuntimeError when the response status is not 2xx."""
    connection = _FakeConnection(status_code=400, chunks=[b"error-body"])

    with (
        patch.object(
            _http2.HttpClientConnection,
            "new",
            return_value=_make_connection_future(connection),
        ),
        patch.object(_http2, "aws_sign_request", return_value=_make_signed_future()),
        patch.object(_http2, "AwsCredentialsProvider"),
        patch.object(_http2, "AwsSigningConfig"),
    ):
        gen = _http2.stream_request(
            url="https://polly.eu-west-1.amazonaws.com/v1/speech-streams",
            method="POST",
            headers={"Content-Type": "application/vnd.amazon.eventstream"},
            body=b"request-body",
            region="eu-west-1",
            service="polly",
        )

        with pytest.raises(RuntimeError, match="400"):
            async for _ in gen:
                pass
