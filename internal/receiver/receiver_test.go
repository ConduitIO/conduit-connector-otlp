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
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// harness runs a Receiver and a reader that acks what it reads when autoAck.
type harness struct {
	t       *testing.T
	r       *Receiver
	client  plogotlp.GRPCClient
	conn    *grpc.ClientConn
	mu      sync.Mutex
	read    []opencdc.Record
	autoAck bool
	readErr error
	cancel  context.CancelFunc
}

func newHarness(t *testing.T, autoAck bool, mut func(*Options)) *harness {
	t.Helper()
	o := validOptions()
	o.SenderExportTimeout = 10 * time.Second
	o.AckTimeout = 2 * time.Second
	if mut != nil {
		mut(&o)
	}
	r, err := New(o, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(r.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(1<<30)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{t: t, r: r, client: plogotlp.NewGRPCClient(conn), conn: conn, autoAck: autoAck, cancel: cancel}
	go h.pump(ctx)
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		_ = r.Close(context.Background())
	})
	return h
}

func (h *harness) pump(ctx context.Context) {
	for {
		recs, err := h.r.Read(ctx, 100)
		if err != nil {
			h.mu.Lock()
			if !errors.Is(err, context.Canceled) {
				h.readErr = err
			}
			h.mu.Unlock()
			return
		}
		h.mu.Lock()
		h.read = append(h.read, recs...)
		ack := h.autoAck
		h.mu.Unlock()
		if ack {
			for _, rec := range recs {
				if err := h.r.Ack(rec.Position); err != nil {
					h.t.Errorf("ack: %v", err)
				}
			}
		}
	}
}

func (h *harness) records() []opencdc.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]opencdc.Record(nil), h.read...)
}

func (h *harness) ackAll() {
	for _, rec := range h.records() {
		_ = h.r.Ack(rec.Position)
	}
}

func logs(n int, pad int) plogotlp.ExportRequest {
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for i := 0; i < n; i++ {
		lr := sl.LogRecords().AppendEmpty()
		lr.Body().SetStr(strings.Repeat("x", pad))
		lr.Attributes().PutInt("seq", int64(i))
	}
	return plogotlp.NewExportRequestFromLogs(ld)
}

func (h *harness) export(ctx context.Context, req plogotlp.ExportRequest) error {
	_, err := h.client.Export(ctx, req)
	return err //nolint:wrapcheck // tests inspect the gRPC status
}

// wantUnavailable checks the one refusal the receiver may send: UNAVAILABLE
// with RetryInfo, carrying the code.
func wantUnavailable(t *testing.T, err error, code string) {
	t.Helper()
	st, _ := status.FromError(err)
	if st.Code() != codes.Unavailable || !strings.Contains(st.Message(), code) {
		t.Fatalf("want UNAVAILABLE %s, got %v", code, err)
	}
	for _, d := range st.Details() {
		if _, ok := d.(*errdetails.RetryInfo); ok {
			return
		}
	}
	t.Fatalf("UNAVAILABLE without RetryInfo: %v", err)
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("%s: not true within 5s", what)
}

// Invariant 1: success only after Source.Ack for every record.
func TestExport_AnswersOnlyAfterEveryAck(t *testing.T) {
	h := newHarness(t, false, nil)
	done := make(chan error, 1)
	go func() { done <- h.export(context.Background(), logs(3, 1)) }()
	eventually(t, "3 records read", func() bool { return len(h.records()) == 3 })
	recs := h.records()
	for _, rec := range recs[:2] {
		if err := h.r.Ack(rec.Position); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-done:
		t.Fatalf("answered (%v) with 1 of 3 records unacknowledged", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := h.r.Ack(recs[2].Position); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("export: %v", err)
	}
}

func TestExport_EmptyRequestSucceeds(t *testing.T) {
	h := newHarness(t, false, nil)
	if err := h.export(context.Background(), plogotlp.NewExportRequest()); err != nil {
		t.Fatal(err)
	}
}

func TestExport_AckTimeoutIsUnavailable(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.AckTimeout = 200 * time.Millisecond })
	wantUnavailable(t, h.export(context.Background(), logs(2, 1)), CodeAckTimeout)
	// The records stay in flight: a late ack is still accepted.
	h.ackAll()
}

// O5: the caller's deadline is shorter than ackTimeout; the answer must come
// before it, as UNAVAILABLE, never DEADLINE_EXCEEDED from the client side.
func TestExport_AnswersBeforeTheCallersDeadline(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.SenderExportTimeout = 30 * time.Second; o.AckTimeout = 20 * time.Second })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wantUnavailable(t, h.export(ctx, logs(1, 1)), CodeAckTimeout)
}

// O14: over maxRequestBytes is UNAVAILABLE, never a permanent code, and no
// record enters the pipeline.
func TestExport_TooLargeIsUnavailable(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 1000 })
	wantUnavailable(t, h.export(context.Background(), logs(10, 200)), CodeRequestTooLarge)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records emitted for a refused request", n)
	}
	if err := h.export(context.Background(), logs(1, 10)); err != nil {
		t.Fatalf("a small request after the refusal: %v", err)
	}
}

// O15/O17b: over the hard cap the library refuses before the handler; the
// receiver detects it and the source stops with a coded error.
func TestExport_OverHardCapStopsTheSource(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 1000; o.MaxRequestHardCap = 2000 })
	err := h.export(context.Background(), logs(20, 200))
	if st, _ := status.FromError(err); st.Code() != codes.ResourceExhausted {
		t.Fatalf("want the library's RESOURCE_EXHAUSTED, got %v", err)
	}
	eventually(t, "source stopped", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		var e *Error
		return errors.As(h.readErr, &e) && e.Code == CodeRequestOverHardCap
	})
}

// A request between maxRequestBytes and the hard cap must not stop the source.
func TestExport_TooLargeDoesNotStop(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 1000; o.MaxRequestHardCap = 1 << 20 })
	wantUnavailable(t, h.export(context.Background(), logs(10, 200)), CodeRequestTooLarge)
	time.Sleep(100 * time.Millisecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.readErr != nil {
		t.Fatalf("source stopped: %v", h.readErr)
	}
}

func TestExport_BusyIsUnavailable(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.MaxPendingRecords = 3 })
	first := make(chan error, 1)
	go func() { first <- h.export(context.Background(), logs(3, 1)) }()
	eventually(t, "3 records read", func() bool { return len(h.records()) == 3 })
	wantUnavailable(t, h.export(context.Background(), logs(1, 1)), CodeBusy)
	h.ackAll()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}

// A malformed body is kept as one raw record, acked, then answered success.
func TestExport_MalformedBodyIsKept(t *testing.T) {
	h := newHarness(t, true, nil)
	junk := []byte{0xff, 0xff, 0xff, 0x0f, 0x01}
	err := h.conn.Invoke(context.Background(), "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
		&rawMsg{b: junk}, &rawMsg{}, grpc.ForceCodecV2(rawCodec{}))
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	recs := h.records()
	if len(recs) != 1 || recs[0].Metadata[MetaMalformed] != "true" || string(recs[0].Payload.After.Bytes()) != string(junk) {
		t.Fatalf("records %v", recs)
	}
}

func TestExport_UnauthenticatedIsUnavailable(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.AllowUnauthenticated = false; o.BearerTokens = []string{"old", "new"} })
	wantUnavailable(t, h.export(context.Background(), logs(1, 1)), CodeAuthRejected)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer wrong")
	wantUnavailable(t, h.export(ctx, logs(1, 1)), CodeAuthRejected)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records from unauthenticated requests", n)
	}
	ctx = metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer new")
	if err := h.export(ctx, logs(1, 1)); err != nil {
		t.Fatal(err)
	}
}

func TestClose_AnswersUnavailable(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.AckTimeout = 5 * time.Second })
	done := make(chan error, 1)
	go func() { done <- h.export(context.Background(), logs(1, 1)) }()
	eventually(t, "record read", func() bool { return len(h.records()) == 1 })
	start := time.Now()
	go func() { _ = h.r.Close(context.Background()) }()
	err := <-done
	wantUnavailable(t, err, CodeAckTimeout)
	if time.Since(start) > 2*time.Second {
		t.Fatal("shutdown waited for the ack timeout")
	}
}

func TestAck_UnknownPosition(t *testing.T) {
	h := newHarness(t, true, nil)
	var e *Error
	if err := h.r.Ack(opencdc.Position(`{"v":1,"epoch":"other","seq":1}`)); !errors.As(err, &e) || e.Code != CodeUnknownPosition {
		t.Fatalf("got %v", err)
	}
}

// A request whose deadline is already within the margin is refused before any
// record enters the pipeline: its retry must not be a duplicate.
func TestExport_NoTimeLeftEnqueuesNothing(t *testing.T) {
	h := newHarness(t, false, nil)
	ctx, cancel := context.WithTimeout(context.Background(), deadlineMargin/2)
	defer cancel()
	err := h.export(ctx, logs(1, 1))
	if st, _ := status.FromError(err); st.Code() != codes.Unavailable && st.Code() != codes.DeadlineExceeded {
		t.Fatalf("got %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records enqueued for a request with no time left", n)
	}
}
