"""Amazon Polly bidirectional streaming over HTTP/2 with SigV4."""

from polly_streaming.client import PollyStreamError, synthesize_stream

__all__ = ["PollyStreamError", "synthesize_stream"]
__version__ = "0.3.0"
