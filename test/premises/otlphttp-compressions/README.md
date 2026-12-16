# Premise: compressions the Collector's otlphttp exporter sends

Review of #12. Collector `otel/opentelemetry-collector-contrib:0.167.0@sha256:f563e1c93442c64c14b6922c9ec92ef611b74af509987e17014e685d64f2b8d0`,
Docker Desktop on macOS arm64, 2026-12-16. The `otlphttp` exporter was configured with each `compression:` value and
sent 10 records to the premise probe from ConduitIO/conduit#3806, which logged the `Content-Encoding` and the first
bytes of the body (`rawHead` in `recv.jsonl`). Script: `httpcomp.sh.txt`.

| `compression:` | Starts | `Content-Encoding` | First bytes | Format |
| --- | --- | --- | --- | --- |
| gzip (default) | yes | `gzip` | `1f8b08…` | gzip |
| zstd | yes | `zstd` | `28b52ffd…` | zstd frame |
| snappy | yes | `snappy` | `a606c80a…` (varint length) | snappy **block** format, no stream header |
| x-snappy-framed | yes | `x-snappy-framed` | `ff060000734e61507059…` (`sNaPpY`) | snappy framed stream |
| deflate | yes | `deflate` | `789c…` | zlib-wrapped (RFC 1950) |
| zlib | yes | `zlib` | `789c…` | zlib |
| lz4 | yes | `lz4` | `04224d18…` | lz4 frame |
| none | yes | (none) | protobuf | none |
| br | **no**: the configuration is refused at start | | | |

The receiver decodes every one of them (`internal/receiver/http.go`, `TestHTTP_EveryCollectorCompressionDecodes`), and
the chaos test sends through the real Collector with each.
