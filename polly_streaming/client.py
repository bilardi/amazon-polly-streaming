"""Public Amazon Polly bidirectional streaming client.

Composes the lower-level pieces (event-stream encoder/decoder and the
HTTP/2 + SigV4 transport) into a single async generator that takes text and a
voice id and yields PCM audio chunks as they arrive from Polly.

The protocol details (endpoint, headers, request body shape) follow the
AWS Polly bidirectional streaming documentation: voice configuration travels
in ``x-amzn-*`` request headers, and the request body is an event-stream
sequence of one ``TextEvent`` followed by one ``CloseStreamEvent``. The
response body is an event-stream sequence of ``AudioEvent`` messages, each
carrying a chunk of audio bytes.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from polly_streaming._eventstream import encode_messages, parse_stream
from polly_streaming._http2 import stream_request

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class PollyStreamError(RuntimeError):
    """Raised when Polly returns an error event or an unexpected message type."""


def _build_request_body(text: str) -> bytes:
    """Encode a TextEvent and a CloseStreamEvent into event-stream bytes."""
    text_event_headers = {
        ":message-type": "event",
        ":event-type": "TextEvent",
        ":content-type": "application/json",
    }
    text_event_payload = json.dumps({"text": text}).encode("utf-8")

    close_event_headers = {
        ":message-type": "event",
        ":event-type": "CloseStreamEvent",
        ":content-type": "application/json",
    }
    close_event_payload = b""

    return encode_messages(
        [
            (text_event_headers, text_event_payload),
            (close_event_headers, close_event_payload),
        ]
    )


def _header_value(headers: object, name: str) -> str | None:
    """Return the string value of `name` in `headers`, or None if absent.

    `botocore` exposes message headers as a plain `dict` at runtime but ships
    no type stubs for `EventStreamMessage`; this helper normalises access.
    """
    if not isinstance(headers, dict):
        return None
    value = headers.get(name)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    if isinstance(value, str):
        return value
    return None


async def synthesize_stream(  # noqa: PLR0913
    *,
    text: str,
    voice_id: str,
    region: str = "eu-west-1",
    engine: str = "generative",
    language_code: str = "en-US",
    output_format: str = "pcm",
    sample_rate: str = "16000",
) -> AsyncIterator[bytes]:
    """Synthesize ``text`` via Polly bidirectional streaming and yield PCM audio chunks.

    Builds the event-stream request body (TextEvent + CloseStreamEvent), POSTs it
    to ``polly.<region>.amazonaws.com/v1/synthesisStream`` over HTTP/2 with SigV4,
    and yields each ``AudioEvent`` payload as it arrives.

    Args:
        text: The text to synthesize.
        voice_id: Polly voice id (e.g. ``"Matthew"``).
        region: AWS region for the Polly endpoint.
        engine: Polly engine name; defaults to ``"generative"``.
        language_code: BCP-47 language code (e.g. ``"en-US"``).
        output_format: Audio format (``"pcm"`` or ``"mp3"``).
        sample_rate: Sample rate in Hz, as a string (e.g. ``"16000"``).

    Yields:
        Bytes of audio for each ``AudioEvent`` received from Polly, in order.

    Raises:
        PollyStreamError: if Polly returns a non-event message or an event of
            an unexpected type that signals a server-side error.
    """
    host = f"polly.{region}.amazonaws.com"
    url = f"https://{host}/v1/synthesisStream"
    headers = {
        "host": host,
        "content-type": "application/json",
        "x-amzn-Engine": engine,
        "x-amzn-LanguageCode": language_code,
        "x-amzn-OutputFormat": output_format,
        "x-amzn-SampleRate": sample_rate,
        "x-amzn-VoiceId": voice_id,
    }

    body = _build_request_body(text)

    response_chunks = stream_request(
        url=url,
        method="POST",
        headers=headers,
        body=body,
        region=region,
        service="polly",
    )

    async for message in parse_stream(response_chunks):
        message_type = _header_value(message.headers, ":message-type")
        event_type = _header_value(message.headers, ":event-type")

        if message_type != "event":
            error_message = (
                f"Polly returned a non-event message: :message-type={message_type!r}, "
                f"payload={message.payload!r}"
            )
            raise PollyStreamError(error_message)

        if event_type == "AudioEvent":
            yield bytes(message.payload)
            continue

        # Skip non-audio events (e.g. metadata events Polly may emit). Any
        # truly fatal server error would arrive as a non-event message and is
        # handled above.
