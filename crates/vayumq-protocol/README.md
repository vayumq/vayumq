# vayumq-protocol

Apache Kafka® wire-protocol message types and their encoders/decoders, used by VayuMQ.

This is VayuMQ's maintained copy of [kafka-protocol-rs](https://github.com/tychedelia/kafka-protocol-rs)
(MIT OR Apache-2.0, see `LICENSE-MIT`, `LICENSE-APACHE` and `AUTHORS`). It starts from upstream
commit `37fed76`: release 0.18.0 plus the fix that bounds string and byte pre-allocations, which a
crafted frame could otherwise use to exhaust memory. All credit for the original work goes to its
authors.

- `src/messages/` is generated from Apache Kafka's message JSON specs by `protocol_codegen/`.
- To pull a later upstream change: diff `upstream/src` against `src/` for the commits you want and
  apply them, run `cargo test` and the VayuMQ fuzz suite, and bump `version`.
- Changes VayuMQ makes here are listed below so they can be offered upstream.

## Changes from upstream
- Package renamed to `vayumq-protocol` (library name stays `kafka_protocol`).
- Default features are `client` + `broker`; compression features stay optional.
- Integration tests that need Docker (testcontainers) are not included.
- `protocol_codegen` reads newer specs from `protocol_codegen/specs/` over the 4.1.0 ones:
  StreamsGroupHeartbeat and StreamsGroupDescribe (unstable in 4.1.0), from apache/kafka trunk.
  The spec parser accepts their `headerVersions` key.
