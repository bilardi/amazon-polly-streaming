"""AWS event-stream binary format parser wrapping botocore.eventstream.

This module provides two interfaces:

- `EventStreamParser`: stateful, sync-friendly. Accumulates bytes via `feed(...)`
  and returns the list of complete messages decoded so far.
- `parse_stream(...)`: async iterator wrapper. Consumes an async iterator of
  byte chunks and yields each complete message.

Both reuse `botocore.eventstream.EventStreamBuffer` for the actual parsing.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from botocore.eventstream import EventStreamBuffer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from botocore.eventstream import EventStreamMessage


class EventStreamParser:
    """Sync stateful parser for AWS event-stream framing."""

    def __init__(self) -> None:
        """Initialize with an empty buffer."""
        self._buffer = EventStreamBuffer()

    def feed(self, data: bytes) -> list[EventStreamMessage]:
        """Add bytes to the buffer; return any complete messages now decoded.

        Args:
            data: Raw bytes from the network. May be a partial message, a full
                message, or multiple messages concatenated.

        Returns:
            List of complete `EventStreamMessage` objects decoded after this
            chunk. Empty if the buffer does not yet contain a full message.
        """
        self._buffer.add_data(data)
        return list(self._buffer)

    def reset(self) -> None:
        """Reset the internal buffer to an empty state."""
        self._buffer = EventStreamBuffer()


async def parse_stream(
    chunks: AsyncIterator[bytes],
) -> AsyncIterator[EventStreamMessage]:
    """Consume an async iterator of bytes and yield each complete message.

    Args:
        chunks: Async iterator producing byte chunks from a streaming HTTP body.

    Yields:
        Each complete `EventStreamMessage` as soon as enough bytes have arrived
        to decode it.
    """
    parser = EventStreamParser()
    async for chunk in chunks:
        for msg in parser.feed(chunk):
            yield msg
