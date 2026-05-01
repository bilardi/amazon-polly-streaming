"""Test the public `synthesize_stream` client API."""

from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

from polly_streaming._eventstream import encode_message, encode_messages
from polly_streaming.client import PollyStreamError, synthesize_stream

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

_AUDIO_EVENT_HEADERS = {
    ":message-type": "event",
    ":event-type": "AudioEvent",
    ":content-type": "application/octet-stream",
}
_TEXT_EVENT_HEADERS = {
    ":message-type": "event",
    ":event-type": "TextEvent",
    ":content-type": "application/json",
}
_NON_EVENT_HEADERS = {
    ":message-type": "exception",
    ":event-type": "InternalFailureException",
    ":content-type": "application/json",
}


def _make_chunks(body: bytes) -> AsyncIterator[bytes]:
    """Wrap `body` into a single-chunk async iterator."""

    async def gen() -> AsyncIterator[bytes]:
        yield body

    return gen()


@pytest.mark.asyncio
async def test_synthesize_stream_yields_audio_chunks_from_audio_events() -> None:
    """`synthesize_stream` yields the payload of each AudioEvent in order."""
    body = encode_messages(
        [
            (_AUDIO_EVENT_HEADERS, b"chunk_a"),
            (_AUDIO_EVENT_HEADERS, b"chunk_b"),
        ]
    )

    with patch(
        "polly_streaming.client.stream_request",
        return_value=_make_chunks(body),
    ):
        received = [chunk async for chunk in synthesize_stream(text="hello", voice_id="Matthew")]

    assert received == [b"chunk_a", b"chunk_b"]


@pytest.mark.asyncio
async def test_synthesize_stream_skips_non_audio_event_messages() -> None:
    """`synthesize_stream` does not yield non-AudioEvent event messages."""
    body = encode_messages(
        [
            (_TEXT_EVENT_HEADERS, b'{"text": "ignored"}'),
            (_AUDIO_EVENT_HEADERS, b"only_audio"),
        ]
    )

    with patch(
        "polly_streaming.client.stream_request",
        return_value=_make_chunks(body),
    ):
        received = [chunk async for chunk in synthesize_stream(text="hello", voice_id="Matthew")]

    assert received == [b"only_audio"]


@pytest.mark.asyncio
async def test_synthesize_stream_raises_on_non_event_message() -> None:
    """`synthesize_stream` raises `PollyStreamError` when `:message-type` is not `event`."""
    body = encode_message(_NON_EVENT_HEADERS, b'{"message": "boom"}')

    with patch(
        "polly_streaming.client.stream_request",
        return_value=_make_chunks(body),
    ):
        gen = synthesize_stream(text="hello", voice_id="Matthew")
        with pytest.raises(PollyStreamError, match="non-event"):
            async for _ in gen:
                pass


@pytest.mark.asyncio
async def test_synthesize_stream_passes_voice_config_in_headers() -> None:
    """`synthesize_stream` forwards voice/engine/format/rate as `x-amzn-*` headers."""
    body = encode_message(_AUDIO_EVENT_HEADERS, b"audio")
    captured: dict[str, object] = {}

    def fake_stream_request(**kwargs: object) -> AsyncIterator[bytes]:
        captured.update(kwargs)
        return _make_chunks(body)

    with patch("polly_streaming.client.stream_request", side_effect=fake_stream_request):
        async for _ in synthesize_stream(
            text="ciao",
            voice_id="Matthew",
            region="eu-west-1",
            engine="generative",
            language_code="en-US",
            output_format="pcm",
            sample_rate="16000",
        ):
            pass

    assert captured["url"] == "https://polly.eu-west-1.amazonaws.com/v1/synthesisStream"
    assert captured["method"] == "POST"
    assert captured["region"] == "eu-west-1"
    assert captured["service"] == "polly"

    headers = captured["headers"]
    assert isinstance(headers, dict)
    assert headers["x-amzn-Engine"] == "generative"
    assert headers["x-amzn-LanguageCode"] == "en-US"
    assert headers["x-amzn-OutputFormat"] == "pcm"
    assert headers["x-amzn-SampleRate"] == "16000"
    assert headers["x-amzn-VoiceId"] == "Matthew"
    assert headers["content-type"] == "application/json"
