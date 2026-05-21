"""Public Amazon Polly bidirectional streaming client.

Composes the lower-level pieces (HTTP/2 + initial SigV4 transport, smithy
event-stream codec, ``aws_sdk_signers`` rolling chunk signer) into a high-level
``PollyStreamingClient`` whose ``start_speech_synthesis_stream`` method takes
text and a voice id and yields audio chunks as they arrive from Polly.

Wire format (consistent with the AWS Java SDK service model and the
``aws-sdk-transcribe-streaming`` reference client):

* Synthesis parameters (engine, voice, output format, ...) travel in
  ``x-amzn-*`` request headers.
* The request body is an event-stream where each event is itself wrapped in
  another event-stream message carrying ``:date`` and ``:chunk-signature``
  headers (rolling HMAC-SHA256). The seed of the rolling chain is the SigV4
  signature of the initial HTTP request.
* Inner events are: one ``TextEvent`` (JSON ``{"Text": ...}``) followed by
  one ``CloseStreamEvent`` (empty JSON object). After both are written, an
  empty-payload wrapper is written as the wire-level end-of-stream marker
  before closing the body channel.
* The response body is an event-stream of ``AudioEvent`` messages whose
  payloads carry the synthesized audio bytes, plus ``StreamClosedEvent`` and
  framed exception messages (``ServiceFailureException``, ``ValidationException``,
  ``ServiceQuotaExceededException``, ``ThrottlingException``).
"""

from __future__ import annotations

import binascii
import json
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from aws_sdk_signers import AsyncEventSigner, SigV4SigningProperties
from smithy_aws_core.identity import (
    AWSCredentialsIdentity,
    AWSIdentityProperties,
    EnvironmentCredentialsResolver,
)
from smithy_aws_event_stream.events import Event, EventHeaderEncoder, EventMessage
from smithy_core.aio.interfaces.identity import IdentityResolver

from amazon_polly_streaming._connection_pool import ConnectionPool
from amazon_polly_streaming._http2 import (
    _open_connection,  # pyright: ignore[reportPrivateUsage]
    open_stream,
)
from amazon_polly_streaming.exceptions import ServiceException, exception_for_type

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from awscrt.http import HttpClientConnection

_HTTPS_PORT = 443

AWSCredentialsResolver = IdentityResolver[AWSCredentialsIdentity, AWSIdentityProperties]

_TEXT_EVENT_HEADERS: dict[str, str] = {
    ":message-type": "event",
    ":event-type": "TextEvent",
    ":content-type": "application/json",
}
_CLOSE_EVENT_HEADERS: dict[str, str] = {
    ":message-type": "event",
    ":event-type": "CloseStreamEvent",
    ":content-type": "application/json",
}


def _header_value(headers: object, name: str) -> str | None:
    """Return the string value of ``name`` in ``headers``, or None if absent."""
    if not isinstance(headers, dict):
        return None
    value = headers.get(name)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    if isinstance(value, str):
        return value
    return None


class _AsyncByteStreamAdapter:
    """Adapt an ``AsyncIterator[bytes]`` to the smithy ``AsyncByteStream`` protocol.

    ``Event.decode_async`` reads exact byte counts from an ``AsyncByteStream``;
    the awscrt-driven response yields arbitrary-sized chunks. This adapter
    buffers chunks and serves precise ``read(n)`` requests, returning fewer
    bytes than requested only at end of stream.
    """

    def __init__(self, chunks: AsyncIterator[bytes]) -> None:
        """Wrap an async iterator of byte chunks."""
        self._chunks = chunks
        self._buffer = bytearray()
        self._exhausted = False

    async def read(self, size: int = -1) -> bytes:
        """Read up to ``size`` bytes; block until enough bytes arrive or the stream ends."""
        if size < 0:
            while not self._exhausted:
                try:
                    chunk = await anext(self._chunks)
                except StopAsyncIteration:
                    self._exhausted = True
                    break
                self._buffer.extend(chunk)
            result = bytes(self._buffer)
            self._buffer.clear()
            return result
        while len(self._buffer) < size and not self._exhausted:
            try:
                chunk = await anext(self._chunks)
            except StopAsyncIteration:
                self._exhausted = True
                break
            self._buffer.extend(chunk)
        out = bytes(self._buffer[:size])
        del self._buffer[:size]
        return out


@asynccontextmanager
async def _acquire_polly_connection(
    pool: ConnectionPool, host: str, port: int, *, use_pool: bool
) -> AsyncGenerator[HttpClientConnection]:
    """Yield a Polly HTTP/2 connection: a pooled lease if ``use_pool``, else one-shot.

    Pooled path: lease via ``pool.acquire_connection``, returned to idle on
    exit. One-shot path: open a fresh single-use connection; not explicitly
    closed on exit (the awscrt connection is released by GC once it goes out
    of scope).
    """
    if use_pool:
        async with pool.acquire_connection(host=host, port=port) as connection:
            yield connection
    else:
        connection = await _open_connection(host, port)
        yield connection


class PollyStreamingClient:
    """High-level client for Amazon Polly bidirectional streaming.

    Mirrors the ``TranscribeStreamingClient`` shape from
    ``aws-sdk-transcribe-streaming``: instantiate once for a given region and
    credentials resolver, then call ``start_speech_synthesis_stream`` for each
    utterance.
    """

    def __init__(
        self,
        region: str = "eu-central-1",
        credentials_resolver: AWSCredentialsResolver | None = None,
        pool_size: int = 8,
    ) -> None:
        """Bind the client to ``region`` and configure the credentials resolver and pool.

        Args:
            region: AWS region for the Polly endpoint. Bidirectional streaming
                is available in a subset of regions; default ``eu-central-1``
                (Frankfurt, the closest European region with bidirectional
                streaming support at the time of writing).
            credentials_resolver: Resolver of AWS credentials, must implement
                ``IdentityResolver[AWSCredentialsIdentity, AWSIdentityProperties]``.
                Default ``EnvironmentCredentialsResolver()``: reads
                ``AWS_ACCESS_KEY_ID`` + ``AWS_SECRET_ACCESS_KEY`` (and optionally
                ``AWS_SESSION_TOKEN`` for temporary credentials) from env. Pass
                ``AwsCrtCredentialsResolver()`` for the full awscrt chain
                (profile, file, IMDS, ECS) or any custom resolver.
            pool_size: Maximum number of concurrent HTTP/2 connections kept by
                this client's connection pool per (host, port) key. Default
                ``8`` covers up to 8 concurrent Polly streams without queueing
                (e.g. broadcasting to 8 distinct target languages in a fan-out
                scenario). Raise it for events with more concurrent target
                languages; calls beyond the pool capacity wait for a lease to
                be released before opening their stream.
        """
        self._region = region
        self._credentials_resolver: AWSCredentialsResolver = (
            credentials_resolver or EnvironmentCredentialsResolver()
        )
        self._pool = ConnectionPool(max_size_per_key=pool_size)

    @property
    def region(self) -> str:
        """The AWS region bound to this client."""
        return self._region

    async def start_speech_synthesis_stream(  # noqa: PLR0913
        self,
        *,
        text: str,
        voice_id: str,
        engine: str = "generative",
        language_code: str = "en-US",
        output_format: str = "mp3",
        sample_rate: str = "24000",
        use_pool: bool = True,
    ) -> AsyncIterator[bytes]:
        """Synthesize ``text`` via Polly bidirectional streaming and yield audio chunks.

        Opens an HTTP/2 connection to ``polly.<region>.amazonaws.com``, signs
        the initial request with SigV4, then writes one ``TextEvent`` and one
        ``CloseStreamEvent`` (each wrapped with a rolling chunk-signature via
        ``aws_sdk_signers.AsyncEventSigner``) on the body channel. As Polly
        responds, decodes the inbound event stream and yields the bytes of
        every ``AudioEvent``.

        Args:
            text: The text to synthesize.
            voice_id: Polly voice id (must be a generative voice supporting
                bidirectional streaming, e.g. ``"Matthew"``).
            engine: Polly engine name. Currently only ``"generative"`` is
                supported by the bidirectional streaming API.
            language_code: BCP-47 language code (only used for bilingual voices).
            output_format: Audio format (``"mp3"``, ``"pcm"``, ``"ogg_vorbis"``,
                ...). Default ``"mp3"``.
            sample_rate: Sample rate in Hz, as a string. Default ``"24000"``.
            use_pool: If ``True`` (default), reuse a cached HTTP/2 connection
                from this client's connection pool (configured via
                ``pool_size`` on ``__init__``), avoiding TLS handshake and
                HTTP/2 settings exchange between calls to the same Polly
                endpoint. Disable for one-shot scripts where the cache adds
                complexity without benefit.

        Yields:
            Bytes of audio for each ``AudioEvent`` received from Polly, in order.

        Raises:
            ServiceException: base class for any service-side error. Subclasses
                (``ServiceFailureException``, ``ValidationException``,
                ``ServiceQuotaExceededException``, ``ThrottlingException``)
                are raised when Polly returns a framed exception with a
                recognised ``:exception-type`` header.
            RuntimeError: on transport failures (HTTP non-2xx, TLS / HTTP/2
                negotiation, missing credentials).
        """
        host = f"polly.{self._region}.amazonaws.com"
        url = f"https://{host}/v1/synthesisStream"
        headers = {
            "host": host,
            "content-type": "application/vnd.amazon.eventstream",
            "x-amzn-Engine": engine,
            "x-amzn-LanguageCode": language_code,
            "x-amzn-OutputFormat": output_format,
            "x-amzn-SampleRate": sample_rate,
            "x-amzn-VoiceId": voice_id,
        }

        signing_props: SigV4SigningProperties = {
            "region": self._region,
            "service": "polly",
        }

        async with _acquire_polly_connection(
            self._pool, host, _HTTPS_PORT, use_pool=use_pool
        ) as connection:
            handle = await open_stream(
                url=url,
                method="POST",
                headers=headers,
                region=self._region,
                service="polly",
                connection=connection,
            )

            identity = await self._credentials_resolver.get_identity(
                properties=AWSIdentityProperties()
            )
            signer = AsyncEventSigner(
                initial_signature=binascii.hexlify(handle.initial_signature),
                event_encoder_cls=EventHeaderEncoder,
            )

            text_event = EventMessage(
                headers=dict(_TEXT_EVENT_HEADERS),
                payload=json.dumps({"Text": text}).encode("utf-8"),
            )
            signed_text = await signer.sign(
                event=text_event, identity=identity, properties=signing_props
            )
            handle.body.write(signed_text.encode())

            close_event = EventMessage(
                headers=dict(_CLOSE_EVENT_HEADERS),
                payload=b"{}",
            )
            signed_close = await signer.sign(
                event=close_event, identity=identity, properties=signing_props
            )
            handle.body.write(signed_close.encode())

            terminator = await signer.sign_empty(
                event=EventMessage(), identity=identity, properties=signing_props
            )
            handle.body.write(terminator.encode())
            handle.body.end_stream()

            source = _AsyncByteStreamAdapter(handle.response_chunks)
            while True:
                event = await Event.decode_async(source)
                if event is None:
                    return
                message = event.message
                message_type = _header_value(message.headers, ":message-type")

                if message_type == "event":
                    event_type = _header_value(message.headers, ":event-type")
                    if event_type == "AudioEvent":
                        yield bytes(message.payload)
                    continue

                if message_type == "exception":
                    exception_type = _header_value(message.headers, ":exception-type")
                    exception_class = exception_for_type(exception_type)
                    payload_text = bytes(message.payload).decode("utf-8", errors="replace")
                    raise exception_class(payload_text)

                error_message = (
                    f"Polly returned an unexpected message: :message-type={message_type!r}, "
                    f"headers={message.headers!r}, "
                    f"payload={message.payload!r}"
                )
                raise ServiceException(error_message)
