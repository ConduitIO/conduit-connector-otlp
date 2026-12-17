# Conduit Connector for <!-- readmegen:name -->Otlp<!-- /readmegen:name --> (OpenTelemetry logs)

[Conduit](https://conduitdata.io) connector for <!-- readmegen:name -->Otlp<!-- /readmegen:name -->.

<!-- readmegen:description -->
Receives OTLP logs over gRPC and HTTP and answers each export only after Conduit
has acknowledged every record in it, so the sender's queue and retry
window cover a Conduit outage. One record per LogRecord, with its resource
and scope.<!-- /readmegen:description -->

## Source

The source is an OTLP logs receiver (gRPC and HTTP). Each export is answered only after Conduit has acknowledged
every record of it, so a sender's own retry and queue cover a Conduit outage. The design, and the sender behaviour it
relies on (verified against the OpenTelemetry Collector), are in ConduitIO/conduit
`docs/design-documents/20261214-security-data-connectors.md` (section 1d) and its OTLP premises addendum.

**Intake:** OTLP/gRPC on `address` (4317) and OTLP/HTTP on `http.address` (4318, `POST /v1/logs`,
`application/x-protobuf` or `application/json`, gzip or not; `none` turns it off). Both share the same ledger and
auth.

### What the receiver answers

- **Success** only after Conduit acknowledged every record of the export. The sender deletes the data on success.
- **`UNAVAILABLE` with `RetryInfo`** (gRPC) or **503 with `Retry-After`** (HTTP) for everything else, so the sender keeps the data and retries: the records were
  not acknowledged within `ackTimeout` (they stay in flight; the retry may duplicate them), the caller's deadline is
  near, the pending limits are reached, the receiver is shutting down, the request is over `maxRequestBytes`
  (`otlp.request_too_large`), or the bearer token is wrong (`otlp.auth_rejected`). A Collector drops data on
  `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `RESOURCE_EXHAUSTED` without `RetryInfo`, HTTP 400, 413 and 500, and on a
  partial success, so the receiver never sends them. Over HTTP that includes a wrong path or method (a misconfigured
  sender keeps its data) and a body over `maxRequestBytes`, which is read only up to the limit, compressed and
  decompressed.
- A request over `maxRequestHardCap` (256 MiB) is refused by the gRPC library before the receiver sees it, and the
  sender drops it. The source detects it and stops with `otlp.request_over_hard_cap` (a decided, bounded residual: a
  Collector at its defaults accepts at most 4 MiB per request).
- A body that is not an OTLP request (undecodable, a broken gzip stream, an unknown content type or encoding, or a gRPC
  body its decompressor cannot read) is kept as one raw record with its bytes as received (`otlp.malformed=true`),
  acknowledged, then answered with success.
- Compression: every one the Collector offers (0.167.0). gRPC: gzip, zstd, snappy. HTTP: gzip, zstd, snappy (block),
  x-snappy-framed, deflate and zlib (both zlib-wrapped), lz4. Fixtures in `test/premises/`.
- `GET /` on the HTTP address answers 200 for health checks, and 503 once the source has stopped with a coded error.
- Anything the gRPC library still answers before the receiver runs (for example `UNIMPLEMENTED` for an unknown
  compression) is dropped by the sender, so the source stops with `otlp.request_refused_by_library`.
- A request whose handling panics is kept as one raw record with its bytes (`otlp.malformed=true`,
  `otlp.handler_panic=true`), acknowledged, then answered with success, so a request that panics every time is not
  retried until the sender drops it. If some of its records were already enqueued, they may arrive twice. If keeping
  it panics too, the source stops with `otlp.handler_panic`; the sender still holds the request.
- Every refusal and stop is a coded log line (`otlp.request_too_large`, `otlp.ack_timeout`, ...). A standalone
  connector has no metrics endpoint, so the coded logs are the signal.

### Sender profile

`sender.profile` is required. `collector-persistent-queue` (an OpenTelemetry Collector whose `sending_queue` has
`storage`) is admitted when `sender.retryWindow` is `unlimited` (the Collector's `retry_on_failure.max_elapsed_time:
0`) or at least `minSenderRetryWindow` (1h). The Collector deletes a queued item when `max_elapsed_time` runs out,
persistent queue or not; its default is 5 minutes, which is refused. `sdk` and `collector-memory-queue` senders lose
undelivered data on restart and are refused unless `sender.allowVolatileQueue` is set. A Collector configured for this
receiver:

```yaml
exporters:
  otlp_grpc:
    endpoint: conduit.example.com:4317
    headers:
      authorization: "Bearer ${env:CONDUIT_OTLP_TOKEN}"
    timeout: 5s                 # sender.exportTimeout
    retry_on_failure:
      max_elapsed_time: 0       # sender.retryWindow: unlimited
    sending_queue:
      storage: file_storage     # collector-persistent-queue
```

### Records

One record per LogRecord. The payload is the OTLP/JSON encoding of a one-record `LogsData` with the record's resource
and scope (exact: int64 as strings, bytes as base64), or protobuf with `payload.format: otlp-proto`. A record with a
string that is not valid UTF-8 is always protobuf (`otlp.invalid_utf8=true`). `opencdc.createdAt` is the record's
time, else its observed time, else unset (`otlp.time_source`). Metadata also carries the exact time strings, severity,
trace and span ids, event name, `service.name`, scope name and version.

### Configuration

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "otlp"
        type: source
        settings:
          # SenderProfile declares what sends to this receiver:
          # `collector-persistent-queue` (an OpenTelemetry Collector whose
          # sending_queue has storage, admitted), `collector-memory-queue` or
          # `sdk` (refused unless sender.allowVolatileQueue is set: they lose
          # undelivered data on restart).
          # Type: string
          # Required: yes
          sender.profile: ""
          # AckTimeout is how long an export waits for its records to be
          # acknowledged before it is answered UNAVAILABLE (the records stay in
          # flight; the sender's retry may duplicate them). Zero takes half of
          # sender.exportTimeout.
          # Type: duration
          # Required: no
          ackTimeout: "0s"
          # Address is the gRPC listen address (host:port). OTLP/gRPC uses 4317.
          # Type: string
          # Required: no
          address: "127.0.0.1:4317"
          # AllowUnauthenticated accepts requests without a token. Only on a
          # loopback address.
          # Type: bool
          # Required: no
          allowUnauthenticated: "false"
          # AuthBearerTokens are the accepted bearer tokens (`authorization:
          # Bearer <token>`). Several allow rotation. Required unless
          # allowUnauthenticated is set on a loopback address. A request without
          # a valid token is answered UNAVAILABLE, not UNAUTHENTICATED, because
          # a Collector drops data on UNAUTHENTICATED.
          # Type: string
          # Required: no
          auth.bearer.tokens: ""
          # HTTPAddress is the OTLP/HTTP listen address (host:port; POST
          # /v1/logs, protobuf or OTLP/JSON, gzip or not). OTLP/HTTP uses 4318.
          # `none` turns HTTP intake off.
          # Type: string
          # Required: no
          http.address: "127.0.0.1:4318"
          # MaxConcurrentStreams bounds the requests read at once, and so memory
          # (about 4.5 times the request size each).
          # Type: int
          # Required: no
          maxConcurrentStreams: "4"
          # MaxPendingBytes bounds the payload bytes waiting for acknowledgment.
          # Type: int
          # Required: no
          maxPendingBytes: "536870912"
          # MaxPendingRecords bounds the records waiting for acknowledgment. A
          # request that does not fit is answered UNAVAILABLE.
          # Type: int
          # Required: no
          maxPendingRecords: "100000"
          # MaxRequestBytes is the largest request accepted (decompressed). A
          # larger one is answered UNAVAILABLE with otlp.request_too_large; the
          # sender keeps it and retries, so raising this within the sender's
          # retry window loses nothing.
          # Type: int
          # Required: no
          maxRequestBytes: "67108864"
          # MaxRequestHardCap is the gRPC library's limit, at least
          # maxRequestBytes. A request over it is refused by the library before
          # the receiver sees it; the sender drops it, and the source stops with
          # otlp.request_over_hard_cap.
          # Type: int
          # Required: no
          maxRequestHardCap: "268435456"
          # MinSenderRetryWindow is the shortest retry window accepted (floor
          # 15m).
          # Type: duration
          # Required: no
          minSenderRetryWindow: "1h"
          # PayloadFormat is how each record's payload encodes its LogRecord
          # with its resource and scope: `otlp-json` (exact by the OTLP/JSON
          # rules) or `otlp-proto`. A record with a string that is not valid
          # UTF-8 is always `otlp-proto` (metadata otlp.invalid_utf8).
          # Type: string
          # Required: no
          payload.format: "otlp-json"
          # SenderAllowVolatileQueue admits a sender that keeps undelivered data
          # in memory (collector-memory-queue, sdk). That data is lost when the
          # sender restarts or gives up.
          # Type: bool
          # Required: no
          sender.allowVolatileQueue: "false"
          # SenderExportTimeout is the sender's exporter timeout (the
          # Collector's `timeout`, 5s by default). ackTimeout must be below it.
          # Type: duration
          # Required: no
          sender.exportTimeout: "5s"
          # SenderRetryWindow is the Collector's
          # retry_on_failure.max_elapsed_time: a duration, or `unlimited` for
          # max_elapsed_time: 0 (retry forever). The Collector deletes a queued
          # item when it runs out, persistent queue or not, so it must be
          # `unlimited` or at least minSenderRetryWindow. `0` is refused. Its
          # default, 5m, is refused.
          # Type: string
          # Required: no
          sender.retryWindow: ""
          # TLSCertFile and TLSKeyFile enable TLS (both or neither).
          # Type: string
          # Required: no
          tls.certFile: ""
          # TLSKeyFile is the TLS private key file.
          # Type: string
          # Required: no
          tls.keyFile: ""
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "100"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

There is no destination.

## Development

- To install the required tools, run `make install-tools`.
- To generate code (mocks, re-generate `connector.yaml`, update the README,
  etc.), run `make generate`.

## How to build?

Run `make build` to build the connector.

## Testing

- `make test`: unit tests with the race detector.
- `make guardmut`: removes each `// guard:` marker under `internal/` in turn and requires the test named by the marker
  to fail. The baseline of survivors (`.github/guardmut-baseline.txt`) is empty and may only shrink.
- `make test-chaos`: through the Collector's `otlp_grpc` exporter (gzip, zstd, snappy) and `otlphttp` (every
  compression it offers), SIGKILLs the
  receiver, and the Collector feeding it, while 3000 records flow, and checks every record arrives at least once (Docker; the Collector image the premises were verified on, pinned by digest).

## How to release?

The release is done in two steps:

- Bump the version in [connector.yaml](/connector.yaml). This can be done
  with [bump_version.sh](/scripts/bump_version.sh) script, e.g.
  `scripts/bump_version.sh 2.3.4` (`2.3.4` is the new version and needs to be a
  valid semantic version). This will also automatically create a PR for the
  change.
- Tag the connector, which will kick off a release. This can be done
  with [tag.sh](/scripts/tag.sh).

## Planned work

- [ ] Collector-in-Docker integration tests, registry entry, first release.
