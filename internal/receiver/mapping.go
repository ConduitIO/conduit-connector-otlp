// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package receiver

import (
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

// metaTrue is the value of a boolean metadata flag.
const metaTrue = "true"

// Metadata keys set on every record.
const (
	MetaPayloadFormat = "otlp.payload_format"
	MetaInvalidUTF8   = "otlp.invalid_utf8"
	MetaMalformed     = "otlp.malformed"
	MetaHandlerPanic  = "otlp.handler_panic"
	MetaDecodeError   = "otlp.decode_error"
	MetaTime          = "otlp.time_unix_nano"
	MetaObservedTime  = "otlp.observed_time_unix_nano"
	MetaTimeSource    = "otlp.time_source"
	MetaSeverityNum   = "otlp.severity_number"
	MetaSeverityText  = "otlp.severity_text"
	MetaTraceID       = "otlp.trace_id"
	MetaSpanID        = "otlp.span_id"
	MetaEventName     = "otlp.event_name"
	MetaServiceName   = "otlp.resource.service.name"
	MetaScopeName     = "otlp.scope.name"
	MetaScopeVersion  = "otlp.scope.version"
	MetaTransport     = "otlp.transport"
	MetaReceivedAt    = "otlp.received_at"
)

// mapRequest turns an export request into one record per LogRecord, without
// positions. Each payload is a one-record LogsData carrying the record's
// resource and scope, so nothing is flattened away. OTLP/JSON is exact for
// valid strings (int64 as strings, bytes as base64); a record with a string
// that is not valid UTF-8 cannot be carried by JSON, so it is emitted as
// protobuf whatever the format (premise O9').
func mapRequest(req plogotlp.ExportRequest, format, transport string, received time.Time) ([]opencdc.Record, error) {
	logs := req.Logs()
	out := make([]opencdc.Record, 0, logs.LogRecordCount())
	rls := logs.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		service := ""
		if v, ok := rl.Resource().Attributes().Get("service.name"); ok {
			service = v.AsString()
		}
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			sl := sls.At(j)
			lrs := sl.LogRecords()
			for k := 0; k < lrs.Len(); k++ {
				lr := lrs.At(k)
				one := plog.NewLogs()
				nrl := one.ResourceLogs().AppendEmpty()
				rl.Resource().CopyTo(nrl.Resource())
				nrl.SetSchemaUrl(rl.SchemaUrl())
				nsl := nrl.ScopeLogs().AppendEmpty()
				sl.Scope().CopyTo(nsl.Scope())
				nsl.SetSchemaUrl(sl.SchemaUrl())
				lr.CopyTo(nsl.LogRecords().AppendEmpty())

				meta := opencdc.Metadata{MetaTransport: transport, MetaReceivedAt: strconv.FormatInt(received.UnixNano(), 10)}
				valid := plogotlp.NewExportRequestFromLogs(one).ValidateUTF8()
				var payload []byte
				var err error
				f := format
				// Invariant 6: never let JSON replace bytes it cannot carry.
				// guard: otlp-invalid-utf8-proto-payload tests=^TestMap_InvalidUTF8IsProtobuf$ pkgs=./internal/receiver
				if !valid {
					meta[MetaInvalidUTF8] = metaTrue
					f = FormatOTLPProto
				}
				if f == FormatOTLPJSON {
					payload, err = (&plog.JSONMarshaler{}).MarshalLogs(one)
				} else {
					payload, err = (&plog.ProtoMarshaler{}).MarshalLogs(one)
				}
				if err != nil {
					return nil, fmt.Errorf("encoding log record %d: %w", len(out), err)
				}
				meta[MetaPayloadFormat] = f
				fillMeta(meta, lr, sl, service)
				out = append(out, opencdc.Record{
					Operation: opencdc.OperationCreate,
					Metadata:  meta,
					Payload:   opencdc.Change{After: opencdc.RawData(payload)},
				})
			}
		}
	}
	return out, nil
}

func fillMeta(meta opencdc.Metadata, lr plog.LogRecord, sl plog.ScopeLogs, service string) {
	t, obs := uint64(lr.Timestamp()), uint64(lr.ObservedTimestamp())
	meta[MetaTime] = strconv.FormatUint(t, 10)
	meta[MetaObservedTime] = strconv.FormatUint(obs, 10)
	// The record's time, else its observed time, else none: the Collector
	// does not fill observed time for OTLP input, and no time is invented. A
	// value above MaxInt64 nanoseconds cannot be a time.Time; it is treated as
	// unset, never wrapped (invariant 6). The raw values stay in metadata.
	switch {
	case validTime(t):
		meta[MetaTimeSource] = timeSourceTime
		meta.SetCreatedAt(time.Unix(0, int64(t))) //nolint:gosec // checked by validTime
	case validTime(obs):
		meta[MetaTimeSource] = timeSourceObserved
		meta.SetCreatedAt(time.Unix(0, int64(obs))) //nolint:gosec // checked by validTime
	case t > math.MaxInt64 || obs > math.MaxInt64:
		meta[MetaTimeSource] = timeSourceOutOfRange
	default:
		meta[MetaTimeSource] = timeSourceNone
	}
	meta[MetaSeverityNum] = strconv.Itoa(int(lr.SeverityNumber()))
	setIf(meta, MetaSeverityText, lr.SeverityText())
	if id := lr.TraceID(); !id.IsEmpty() {
		meta[MetaTraceID] = hex.EncodeToString(id[:])
	}
	if id := lr.SpanID(); !id.IsEmpty() {
		meta[MetaSpanID] = hex.EncodeToString(id[:])
	}
	setIf(meta, MetaEventName, lr.EventName())
	setIf(meta, MetaServiceName, service)
	setIf(meta, MetaScopeName, sl.Scope().Name())
	setIf(meta, MetaScopeVersion, sl.Scope().Version())
}

// Values of otlp.time_source.
const (
	timeSourceTime       = "time"
	timeSourceObserved   = "observed"
	timeSourceOutOfRange = "out_of_range"
	timeSourceNone       = "none"
)

// validTime reports whether t is a set time that fits time.Unix.
func validTime(t uint64) bool {
	// guard: otlp-time-not-wrapped tests=^TestMap_TimeAboveMaxInt64IsNotWrapped$ pkgs=./internal/receiver
	if t > math.MaxInt64 {
		return false
	}
	return t != 0
}

func setIf(meta opencdc.Metadata, k, v string) {
	if v != "" {
		meta[k] = v
	}
}

// malformedRecord keeps a body that is not an OTLP export request as one raw
// record (DeVaris, 2026-12-15): answering INVALID_ARGUMENT would make the
// sender drop it.
func malformedRecord(body []byte, decodeErr error, transport string, received time.Time) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Metadata: opencdc.Metadata{
			MetaMalformed:     metaTrue,
			MetaDecodeError:   decodeErr.Error(),
			MetaTransport:     transport,
			MetaReceivedAt:    strconv.FormatInt(received.UnixNano(), 10),
			MetaPayloadFormat: "raw",
		},
		Payload: opencdc.Change{After: opencdc.RawData(body)},
	}
}
