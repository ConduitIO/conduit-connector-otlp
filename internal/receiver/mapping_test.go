// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package receiver

import (
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

func sampleLogs() plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "svc")
	rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.30.0")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName("scope")
	sl.Scope().SetVersion("1.2")
	lr := sl.LogRecords().AppendEmpty()
	lr.SetTimestamp(pcommon.Timestamp(1797369032538978001))
	lr.SetSeverityNumber(plog.SeverityNumberWarn)
	lr.SetSeverityText("WARN")
	lr.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	lr.SetEventName("login")
	lr.Body().SetStr("hello <x> & y")
	lr.Attributes().PutInt("big", 9007199254740993)
	lr.Attributes().PutEmptyBytes("bin").FromRaw([]byte{0, 0xff})
	lr.Attributes().PutDouble("d", 1)
	sl.LogRecords().AppendEmpty().Body().SetStr("second, no time")
	return ld
}

func mapLogs(t *testing.T, ld plog.Logs, _ string) []opencdc.Record {
	t.Helper()
	recs, err := mapRequest(plogotlp.NewExportRequestFromLogs(ld), FormatOTLPJSON, "grpc", time.Unix(0, 42))
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

func TestMap_OneRecordPerLogRecordExact(t *testing.T) {
	recs := mapLogs(t, sampleLogs(), FormatOTLPJSON)
	if len(recs) != 2 {
		t.Fatalf("%d records", len(recs))
	}
	r := recs[0]
	back, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(r.Payload.After.Bytes())
	if err != nil {
		t.Fatalf("payload is not OTLP/JSON: %v", err)
	}
	rl := back.ResourceLogs().At(0)
	if v, _ := rl.Resource().Attributes().Get("service.name"); v.Str() != "svc" || rl.SchemaUrl() == "" {
		t.Fatalf("resource lost: %v %q", v.AsString(), rl.SchemaUrl())
	}
	lr := rl.ScopeLogs().At(0).LogRecords().At(0)
	if v, _ := lr.Attributes().Get("big"); v.Int() != 9007199254740993 {
		t.Fatalf("int64 above 2^53 changed: %d", v.Int())
	}
	if v, _ := lr.Attributes().Get("bin"); string(v.Bytes().AsRaw()) != "\x00\xff" {
		t.Fatal("bytes changed")
	}
	if v, _ := lr.Attributes().Get("d"); v.Type() != pcommon.ValueTypeDouble {
		t.Fatalf("double became %s", v.Type())
	}
	if !strings.Contains(string(r.Payload.After.Bytes()), "hello <x> & y") {
		t.Fatalf("body escaped or changed: %s", r.Payload.After.Bytes())
	}
	want := map[string]string{
		MetaTime: "1797369032538978001", MetaTimeSource: "time", MetaSeverityNum: "13", MetaSeverityText: "WARN",
		MetaTraceID: "0102030405060708090a0b0c0d0e0f10", MetaEventName: "login", MetaServiceName: "svc",
		MetaScopeName: "scope", MetaScopeVersion: "1.2", MetaTransport: "grpc", MetaPayloadFormat: FormatOTLPJSON,
		MetaReceivedAt: "42",
	}
	for k, v := range want {
		if r.Metadata[k] != v {
			t.Errorf("%s = %q, want %q", k, r.Metadata[k], v)
		}
	}
	if c, err := r.Metadata.GetCreatedAt(); err != nil || c.UnixNano() != 1797369032538978001 {
		t.Fatalf("createdAt %v %v", c, err)
	}
	if recs[1].Metadata[MetaTimeSource] != "none" {
		t.Fatalf("time source %q", recs[1].Metadata[MetaTimeSource])
	}
	if _, err := recs[1].Metadata.GetCreatedAt(); err == nil {
		t.Fatal("createdAt invented for a record without time")
	}
}

func TestMap_ObservedTimeWhenNoTime(t *testing.T) {
	ld := plog.NewLogs()
	lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.SetObservedTimestamp(pcommon.Timestamp(5))
	r := mapLogs(t, ld, FormatOTLPJSON)[0]
	if r.Metadata[MetaTimeSource] != "observed" {
		t.Fatalf("time source %q", r.Metadata[MetaTimeSource])
	}
	if c, _ := r.Metadata.GetCreatedAt(); c.UnixNano() != 5 {
		t.Fatalf("createdAt %v", c)
	}
}

// O9: invalid UTF-8 reaches the receiver; JSON cannot carry it.
func TestMap_InvalidUTF8IsProtobuf(t *testing.T) {
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.LogRecords().AppendEmpty().Attributes().PutStr("raw", "\xff\xfe ok")
	sl.LogRecords().AppendEmpty().Body().SetStr("fine")
	recs := mapLogs(t, ld, FormatOTLPJSON)
	r := recs[0]
	if r.Metadata[MetaInvalidUTF8] != "true" || r.Metadata[MetaPayloadFormat] != FormatOTLPProto {
		t.Fatalf("metadata %v", r.Metadata)
	}
	back, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(r.Payload.After.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	v, _ := back.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().Get("raw")
	if v.Str() != "\xff\xfe ok" {
		t.Fatalf("bytes changed: %x", v.Str())
	}
	if recs[1].Metadata[MetaPayloadFormat] != FormatOTLPJSON {
		t.Fatal("the next record lost the configured format")
	}
}

// Review B3 on #11: a time above MaxInt64 must not wrap into a wrong createdAt.
func TestMap_TimeAboveMaxInt64IsNotWrapped(t *testing.T) {
	const huge = uint64(1)<<63 + 5
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.LogRecords().AppendEmpty().SetTimestamp(pcommon.Timestamp(huge))
	both := sl.LogRecords().AppendEmpty()
	both.SetTimestamp(pcommon.Timestamp(huge))
	both.SetObservedTimestamp(pcommon.Timestamp(7))
	recs := mapLogs(t, ld, FormatOTLPJSON)
	if recs[0].Metadata[MetaTimeSource] != "out_of_range" || recs[0].Metadata[MetaTime] != "9223372036854775813" {
		t.Fatalf("metadata %v", recs[0].Metadata)
	}
	if c, err := recs[0].Metadata.GetCreatedAt(); err == nil {
		t.Fatalf("createdAt set to %v for a time above MaxInt64", c)
	}
	if recs[1].Metadata[MetaTimeSource] != "observed" {
		t.Fatalf("time source %q", recs[1].Metadata[MetaTimeSource])
	}
	if c, _ := recs[1].Metadata.GetCreatedAt(); c.UnixNano() != 7 {
		t.Fatalf("createdAt %v", c)
	}
}
