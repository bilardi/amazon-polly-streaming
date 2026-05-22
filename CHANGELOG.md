# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - 2026-05-22
### 🚀 Features
- Expose pool_size parameter on PollyStreamingClient

### 💼 Other
- Release 1.1.0

### 📚 Documentation
- Add usage guide with error handling and connection pool examples

## [1.0.0] - 2026-05-17
### 💼 Other
- Release 1.0.0

### 🚜 Refactor
- Rename to amazon-polly-streaming with PollyStreamingClient API

### 📚 Documentation
- Align Sphinx docs for amazon-polly-streaming

### ⚙️ Miscellaneous Tasks
- Relicense to Apache 2.0 and add awslabs-style governance files

## [0.3.0] - 2026-05-08
### 🐛 Bug Fixes
- Install runtime deps when verifying TestPyPI install

### 💼 Other
- Release 0.3.0

### 🚜 Refactor
- Replace single-connection pool with multi-connection lease pool

## [0.2.0] - 2026-05-04
### 🚀 Features
- Add HTTP/2 connection pool with use_pool flag

### 💼 Other
- Release 0.2.0

### 📚 Documentation
- Add read the docs documentations

## [0.1.0] - 2026-05-01
### 🚀 Features
- Add SigV4 signer wrapping botocore.auth.SigV4Auth
- Add event-stream parser wrapping botocore.eventstream
- Add awscrt-based HTTP/2 streaming client wrapper
- Add synthesize_stream public client API and event-stream encoder
- Support typed headers (bytes, datetime) in event-stream encoder
- Add EventSigner for rolling HMAC-SHA256 chunk signatures
- Add BufferableByteStream as writable HTTP/2 body channel

### 💼 Other
- Align Makefile with python-prototype and customize release messages
- Release 0.1.0

### 🚜 Refactor
- Open_stream and StreamHandle replace stream_request
- Chunk-sign events in synthesize_stream and remove unused signer

### ⚙️ Miscellaneous Tasks
- Scaffold polly-streaming package
- Add py.typed marker and PyPI metadata for first release

[1.1.0]: https://github.com/bilardi/amazon-polly-streaming/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/bilardi/amazon-polly-streaming/compare/v0.3.0...v1.0.0
[0.3.0]: https://github.com/bilardi/amazon-polly-streaming/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/bilardi/amazon-polly-streaming/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bilardi/amazon-polly-streaming/compare/...v0.1.0

