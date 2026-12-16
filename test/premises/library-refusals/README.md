# Premises: gRPC library refusals and Collector compressions

Review B1 on #11: grpc-go answers some requests itself, before the receiver's handler runs, and the
Collector drops data on those answers. These fixtures record what Collector 0.167.0 does, so the receiver's
handling rests on observed behaviour.

- Collector: `otel/opentelemetry-collector-contrib:0.167.0@sha256:f563e1c93442c64c14b6922c9ec92ef611b74af509987e17014e685d64f2b8d0`,
  Docker Desktop on macOS arm64, 2026-12-16.
- Receiver under test: the premise probe from ConduitIO/conduit#3806 (`harness/otlpprobe.go.txt` there), which
  registers **gzip only**, answering whatever its `mode.json` says.
- Script: `library.sh.txt` (uses the #3806 harness's `lib.sh`).

## Results

| Case | Collector config / receiver answer | What happened | Fixture |
| --- | --- | --- | --- |
| Compressions offered | `otlp_grpc` `compression:` zstd, snappy, lz4, zlib, deflate, none | **gzip, zstd, snappy and none start; lz4, zlib and deflate are refused at start** (`Error: cannot start pipelines: failed to start "otlp_grpc" exporter: unsupported compression type "lz4"`) | `L1-compression-*` |
| zstd or snappy to a gzip-only receiver | `compression: zstd` / `snappy` | grpc-go answers `Unimplemented` (`grpc: Decompressor is not installed for grpc-encoding "zstd"`) before the handler; the Collector logs `Exporting failed. Dropping data.` after one attempt | `L1-compression-zstd`, `L1-compression-snappy` |
| `UNIMPLEMENTED` | receiver answers `Unimplemented` once | one attempt, then `Dropping data` | `L2-collector-on-Unimplemented` |
| `INTERNAL` | receiver answers `Internal` once (what grpc-go answers for a body its decompressor cannot read) | one attempt, then `Dropping data` | `L2-collector-on-Internal` |

## What the receiver does about it

- It registers gzip, zstd and snappy (`internal/receiver/compression.go`), so every compression the Collector
  offers decodes. The chaos test runs through the Collector with each of them.
- Each decompressor never fails: a body it cannot decompress reaches the handler as a marked raw body and is kept
  as a malformed record, so grpc-go never answers `INTERNAL` for it.
- Anything the library still answers before the handler, other than a caller that cancelled or ran out of time,
  stops the source: `otlp.request_over_hard_cap` for `RESOURCE_EXHAUSTED`, `otlp.request_refused_by_library` for
  the rest (for example `UNIMPLEMENTED` from a compression no Collector offers).
