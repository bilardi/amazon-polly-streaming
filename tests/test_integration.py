"""Integration test that hits real AWS Polly. Marked `integration`, deselected by default.

To run this integration test against real Polly:

    AWS_PROFILE=your-profile uv run pytest -m integration

or equivalently with environment variables only:

    AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... uv run pytest -m integration

The test wires ``AwsCrtCredentialsResolver``, which delegates to the awscrt
default credential chain (env vars, ``AWS_PROFILE`` + ``~/.aws/credentials``,
IMDS, ECS), so both invocations above work without exporting credentials
manually.
"""

from __future__ import annotations

import pytest

from amazon_polly_streaming import AwsCrtCredentialsResolver, PollyStreamingClient

_MIN_EXPECTED_AUDIO_BYTES = 1000


@pytest.mark.integration
@pytest.mark.asyncio
async def test_start_speech_synthesis_stream_returns_audio_from_real_polly() -> None:
    """End-to-end smoke test: synthesize a short phrase and assert audio is returned."""
    client = PollyStreamingClient(
        region="eu-central-1",
        credentials_resolver=AwsCrtCredentialsResolver(),
    )
    audio = b""
    async for chunk in client.start_speech_synthesis_stream(
        text="hello world, how are you today",
        voice_id="Matthew",
        engine="generative",
        language_code="en-US",
        output_format="mp3",
        sample_rate="24000",
    ):
        audio += chunk

    assert len(audio) >= _MIN_EXPECTED_AUDIO_BYTES, (
        f"Expected at least {_MIN_EXPECTED_AUDIO_BYTES} bytes of audio, got {len(audio)}"
    )
