"""AWS event-stream binary format parser and encoder.

This module provides three interfaces:

- `EventStreamParser`: stateful, sync-friendly. Accumulates bytes via `feed(...)`
  and returns the list of complete messages decoded so far.
- `parse_stream(...)`: async iterator wrapper. Consumes an async iterator of
  byte chunks and yields each complete message.
- `encode_message(...)` / `encode_messages(...)`: build the binary on-the-wire
  representation of one or more event-stream messages.

Parsing reuses `botocore.eventstream.EventStreamBuffer`. Encoding is
implemented directly with `struct` and `binascii.crc32` because `awscrt`
exposes the encoder only via its connection-oriented RPC client, which is
heavier than what we need here.
"""

from __future__ import annotations

import binascii
import struct
from typing import TYPE_CHECKING

from botocore.eventstream import EventStreamBuffer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from botocore.eventstream import EventStreamMessage

# Header value type code 7 = UTF-8 string (per the AWS event-stream spec).
_HEADER_TYPE_STRING = 7
# Each prelude is 12 bytes: total_length (u32) + headers_length (u32) + crc (u32).
_PRELUDE_LENGTH = 12
# The trailing message CRC is 4 bytes.
_MESSAGE_CRC_LENGTH = 4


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


def _encode_string_header(name: str, value: str) -> bytes:
    """Encode a single string-typed header in event-stream wire format.

    Layout: name_len (u8) | name | value_type (u8) | value_len (u16) | value.
    """
    name_bytes = name.encode("utf-8")
    value_bytes = value.encode("utf-8")
    return (
        bytes([len(name_bytes)])
        + name_bytes
        + bytes([_HEADER_TYPE_STRING])
        + struct.pack(">H", len(value_bytes))
        + value_bytes
    )


def encode_message(headers: dict[str, str], payload: bytes) -> bytes:
    """Encode one event-stream message.

    All headers are emitted as UTF-8 strings (value type 7), which is what the
    Polly request protocol uses (``:message-type``, ``:event-type``,
    ``:content-type``).

    Args:
        headers: Mapping of header name to string value.
        payload: Raw payload bytes (already JSON-encoded for ``TextEvent`` or
            empty for ``CloseStreamEvent``).

    Returns:
        Binary message: prelude (with prelude CRC) + headers + payload +
        trailing message CRC.
    """
    headers_bytes = b"".join(_encode_string_header(name, value) for name, value in headers.items())
    headers_length = len(headers_bytes)
    total_length = _PRELUDE_LENGTH + headers_length + len(payload) + _MESSAGE_CRC_LENGTH

    prelude = struct.pack(">II", total_length, headers_length)
    prelude_with_crc = prelude + struct.pack(">I", binascii.crc32(prelude))

    body = prelude_with_crc + headers_bytes + payload
    return body + struct.pack(">I", binascii.crc32(body))


def encode_messages(messages: Sequence[tuple[dict[str, str], bytes]]) -> bytes:
    """Encode a sequence of (headers, payload) tuples into one byte string.

    Args:
        messages: Ordered list of messages to encode.

    Returns:
        Concatenated binary representation of all messages.
    """
    return b"".join(encode_message(headers, payload) for headers, payload in messages)
