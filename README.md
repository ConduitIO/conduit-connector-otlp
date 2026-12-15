# Conduit Connector for <!-- readmegen:name -->Otlp<!-- /readmegen:name --> (OpenTelemetry logs)

[Conduit](https://conduit.io) connector for <!-- readmegen:name -->Otlp<!-- /readmegen:name -->.

<!-- readmegen:description -->
Receives OTLP logs over gRPC and HTTP and answers each export only after
Conduit has acknowledged every record in it. Scaffold: the receiver is not
implemented yet and the source refuses to open with `otlp.not_implemented`.<!-- /readmegen:description -->

## Source

The source is an OTLP logs receiver (gRPC and HTTP). Each export is answered only after Conduit has acknowledged
every record of it, so a sender's own retry and queue cover a Conduit outage. The design, and the sender behaviour it
relies on (verified against the OpenTelemetry Collector), are in ConduitIO/conduit
`docs/design-documents/20261214-security-data-connectors.md` (section 1d) and its OTLP premises addendum.

**Status: scaffold.** The receiver is not implemented yet: the source refuses to open with `otlp.not_implemented`.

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

Run `make test` to run the unit tests with the race detector, and `make guardmut` to run the guard mutation gate:
it removes each `// guard:` marker under `internal/` in turn and requires the test named by the marker to fail. The
baseline of survivors (`.github/guardmut-baseline.txt`) is empty and may only shrink.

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

- [ ] gRPC receiver: the ledger (answer after ack), sender profiles, mapping, auth.
- [ ] HTTP/protobuf and OTLP/JSON intake.
- [ ] Collector-in-Docker integration tests, registry entry, first release.
