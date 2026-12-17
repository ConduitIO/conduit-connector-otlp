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
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// Review B1 on #11: a body the decompressor cannot decompress must not make
// the library answer INTERNAL (a permanent drop at the sender). It reaches the
// handler as a marked raw body and is kept as a malformed record.
func TestCompression_UndecompressableBodyIsKept(t *testing.T) {
	for _, name := range []string{"gzip", "zstd", "snappy"} {
		t.Run(name, func(t *testing.T) {
			garbage := []byte("definitely not " + name)
			rd, err := encoding.GetCompressor(name).Decompress(bytes.NewReader(garbage))
			if err != nil {
				t.Fatalf("Decompress failed (the library would answer INTERNAL): %v", err)
			}
			body, _ := io.ReadAll(rd)
			raw, why, ok := unmarkRaw(body)
			if !ok || !bytes.Equal(raw, garbage) || !strings.Contains(why, name) {
				t.Fatalf("not a marked raw body: %q %q %v", raw, why, ok)
			}
			h := newHarness(t, true, nil)
			if _, err := h.r.export(context.Background(), body); err != nil {
				t.Fatalf("export: %v", err)
			}
			recs := h.records()
			if len(recs) != 1 || recs[0].Metadata[MetaMalformed] != metaTrue || !bytes.Equal(recs[0].Payload.After.Bytes(), garbage) {
				t.Fatalf("records %v", recs)
			}
		})
	}
}

// Every compression the Collector's otlp_grpc exporter offers decodes.
func TestCompression_CollectorCompressionsRoundTrip(t *testing.T) {
	for _, name := range []string{"gzip", "zstd", "snappy"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, true, nil)
			if _, err := h.client.Export(context.Background(), logs(5, 100), grpc.UseCompressor(name)); err != nil {
				t.Fatalf("export with %s: %v", name, err)
			}
			if n := len(h.records()); n != 5 {
				t.Fatalf("%d records", n)
			}
		})
	}
}

// A decompressed result over the hard cap is cut at cap+1, so the library
// refuses it (the hard-cap stop) instead of expanding a small body without bound.
func TestCompression_DecompressionIsBounded(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 1000; o.MaxRequestHardCap = 4000 })
	_, err := h.client.Export(context.Background(), logs(200, 1000), grpc.UseCompressor("zstd"))
	if st, _ := status.FromError(err); st.Code() != codes.ResourceExhausted {
		t.Fatalf("got %v", err)
	}
	eventually(t, "source stopped", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		var e *Error
		return errors.As(h.readErr, &e) && e.Code == CodeRequestOverHardCap
	})
}

// legacyCompressor sets an encoding the server has not registered, through the
// deprecated per-connection API, so the library answers UNIMPLEMENTED.
type legacyCompressor struct{}

func (legacyCompressor) Do(w io.Writer, p []byte) error {
	_, err := w.Write(p)
	return err //nolint:wrapcheck // test double
}
func (legacyCompressor) Type() string { return "lz4" }

// Review B1 on #11: a library refusal other than the hard cap (here
// UNIMPLEMENTED for an unknown compression) stops the source.
func TestStats_LibraryRefusalStopsTheSource(t *testing.T) {
	h := newHarness(t, true, nil)
	conn, err := grpc.NewClient(h.r.Addr(), grpc.WithTransportCredentials(insecureCreds()),
		grpc.WithCompressor(legacyCompressor{})) //nolint:staticcheck // the only way to send an unregistered encoding
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Invoke(context.Background(), "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
		&rawMsg{b: []byte{}}, &rawMsg{}, grpc.ForceCodecV2(rawCodec{}))
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("want the library's UNIMPLEMENTED, got %v", err)
	}
	eventually(t, "source stopped", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		var e *Error
		return errors.As(h.readErr, &e) && e.Code == CodeRequestRefusedByLibrary
	})
}

// A caller that cancelled or ran out of time is not a refusal.
func TestStats_CallerGoneDoesNotStop(t *testing.T) {
	h := newHarness(t, true, nil)
	s := hardCapStats{r: h.r}
	for _, c := range []codes.Code{codes.Canceled, codes.DeadlineExceeded} {
		ctx := s.TagRPC(context.Background(), &stats.RPCTagInfo{})
		s.HandleRPC(ctx, &stats.End{Error: status.Error(c, "gone")})
	}
	ctx := s.TagRPC(context.Background(), &stats.RPCTagInfo{})
	markHandled(ctx)
	s.HandleRPC(ctx, &stats.End{Error: status.Error(codes.Unavailable, "answered by the handler")})
	select {
	case err := <-h.r.fatal:
		t.Fatalf("stopped: %v", err)
	default:
	}
}

// Review B4 on #11: a request that panics every time is kept once as a raw
// record and answered success after its ack, instead of looping on
// UNAVAILABLE until the sender drops it.
func TestExport_PanicKeepsTheBytesOnce(t *testing.T) {
	h := newHarness(t, true, nil)
	h.r.now = func() time.Time { panic("boom") }
	req := logs(3, 1)
	want, err := req.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.export(context.Background(), req); err != nil {
		t.Fatalf("export: %v", err)
	}
	recs := h.records()
	if len(recs) != 1 {
		t.Fatalf("%d records, want the request once", len(recs))
	}
	r := recs[0]
	if r.Metadata[MetaHandlerPanic] != metaTrue || r.Metadata[MetaMalformed] != metaTrue || !bytes.Equal(r.Payload.After.Bytes(), want) {
		t.Fatalf("record %v %x", r.Metadata, r.Payload.After.Bytes())
	}
}

func insecureCreds() credentials.TransportCredentials { return insecure.NewCredentials() }

// If keeping a panicked request panics too, the source stops with
// otlp.handler_panic instead of answering a retryable refusal forever.
func TestExport_RecoveryPanicStopsTheSource(t *testing.T) {
	h := newHarness(t, true, nil)
	h.r.now = func() time.Time { panic("boom") }
	h.r.keepHook = func() { panic("again") } // keeping the request panics as well
	wantUnavailable(t, h.export(context.Background(), logs(1, 1)), CodeHandlerPanic)
	eventually(t, "source stopped", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		var e *Error
		return errors.As(h.readErr, &e) && e.Code == CodeHandlerPanic
	})
}
