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
package otlp

import (
	"context"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-protocol/pconnector"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// These tests run the source behind the real SDK middleware (NewSource) and
// check the SDK v0.18.4 Source contract: Teardown cancels the Open context,
// waits for Open and Read, returns within seconds, and an Open after Teardown
// errors. Each test first proves, from goroutine stacks, that the code is
// blocked in the site it is about to interrupt, so it cannot pass vacuously.

const teardownBudget = 5 * time.Second

// dial reports whether addr accepts a connection.
func dial(t *testing.T, addr string) (net.Conn, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	return (&net.Dialer{}).DialContext(ctx, "tcp", addr) //nolint:wrapcheck // test helper
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func contractConfig(t *testing.T, batch bool) (map[string]string, string) {
	t.Helper()
	grpcAddr := freeAddr(t)
	cfg := map[string]string{
		"address": grpcAddr, "http.address": freeAddr(t), "allowUnauthenticated": "true",
		"sender.profile": "collector-persistent-queue", "sender.retryWindow": "unlimited",
		"ackTimeout": "4s", "sender.exportTimeout": "10s",
	}
	if batch {
		cfg["sdk.batch.size"] = "10"
		cfg["sdk.batch.delay"] = "50ms"
	}
	return cfg, grpcAddr
}

// driven is a source behind the real middleware (NewSource), driven the way
// the SDK's plugin adapter drives it: the Open context lives until Teardown,
// the Read context is cancelled at Teardown, then the connector's Teardown runs.
type driven struct {
	src        sdk.Source
	openCancel context.CancelFunc
	readCancel context.CancelFunc
	readCtx    func() context.Context
}

func openSource(t *testing.T, cfg map[string]string) *driven {
	t.Helper()
	src := NewSource()
	if err := sdk.Util.ParseConfig(t.Context(), cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	openCtx, openCancel := context.WithCancel(context.Background())
	if err := src.Open(openCtx, nil); err != nil {
		openCancel()
		t.Fatal(err)
	}
	readCtx, readCancel := context.WithCancel(context.Background())
	t.Cleanup(func() { openCancel(); readCancel() })
	return &driven{src: src, openCancel: openCancel, readCancel: readCancel, readCtx: func() context.Context { return readCtx }}
}

func (d *driven) teardown(t *testing.T) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		d.openCancel()
		d.readCancel()
		done <- d.src.Teardown(context.Background())
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Teardown: %v", err)
		}
	case <-time.After(teardownBudget):
		t.Fatalf("Teardown did not return within %s", teardownBudget)
	}
}

func waitForStack(t *testing.T, what, frame string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		buf := make([]byte, 1<<20)
		if strings.Contains(string(buf[:runtime.Stack(buf, true)]), frame) {
			return
		}
	}
	t.Fatalf("%s: no goroutine blocked in %s", what, frame)
}

func eachMode(t *testing.T, f func(t *testing.T, batch bool)) {
	t.Helper()
	for name, batch := range map[string]bool{"passthrough": false, "batching": true} {
		t.Run(name, func(t *testing.T) { t.Helper(); f(t, batch) })
	}
}

// Teardown while a Read waits for records.
func TestContract_TeardownWhileReadIsBlocked(t *testing.T) {
	eachMode(t, func(t *testing.T, batch bool) {
		t.Helper()
		cfg, _ := contractConfig(t, batch)
		d := openSource(t, cfg)
		readDone := make(chan error, 1)
		go func() {
			_, err := d.src.ReadN(d.readCtx(), 10)
			readDone <- err
		}()
		waitForStack(t, "Read", "receiver.(*Receiver).Read(")
		d.teardown(t)
		select {
		case <-readDone: // returned, with a record-less error or a backoff
		case <-time.After(teardownBudget):
			t.Fatal("ReadN did not return after Teardown")
		}
	})
}

// Teardown while an export waits for Conduit's ack: the sender is answered
// UNAVAILABLE, never success (invariant 1), and Teardown does not wait for
// ackTimeout.
func TestContract_TeardownWhileExportAwaitsAck(t *testing.T) {
	eachMode(t, func(t *testing.T, batch bool) {
		t.Helper()
		cfg, grpcAddr := contractConfig(t, batch)
		d := openSource(t, cfg)
		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ld := plog.NewLogs()
		ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
		exported := make(chan error, 1)
		go func() {
			_, err := plogotlp.NewGRPCClient(conn).Export(context.Background(), plogotlp.NewExportRequestFromLogs(ld))
			exported <- err
		}()
		rctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		recs, err := d.src.ReadN(rctx, 10)
		if err != nil || len(recs) != 1 {
			t.Fatalf("read %d records: %v", len(recs), err)
		}
		waitForStack(t, "export", "receiver.(*Receiver).await(")
		start := time.Now()
		d.teardown(t)
		select {
		case err := <-exported:
			if st, _ := status.FromError(err); st.Code() != codes.Unavailable {
				t.Fatalf("export answered %v, want UNAVAILABLE", err)
			}
		case <-time.After(teardownBudget):
			t.Fatal("the export was not answered after Teardown")
		}
		if time.Since(start) >= 4*time.Second {
			t.Fatal("Teardown waited for ackTimeout")
		}
	})
}

// Teardown without Open must not fail or panic.
func TestContract_TeardownWithoutOpen(t *testing.T) {
	if err := NewSource().Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// A failed Open (gRPC address busy, after the HTTP server was started) leaves
// nothing listening, and Teardown after it is clean.
func TestContract_FailedOpenReleasesEverything(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	cfg, _ := contractConfig(t, false)
	cfg["address"] = busy.Addr().String()
	httpAddr := cfg["http.address"]
	src := NewSource()
	if err := sdk.Util.ParseConfig(t.Context(), cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	if err := src.Open(t.Context(), nil); err == nil {
		t.Fatal("Open succeeded on a busy gRPC address")
	}
	if c, err := dial(t, httpAddr); err == nil {
		c.Close()
		t.Fatalf("the HTTP listener on %s outlived the failed Open", httpAddr)
	}
	if err := src.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown after a failed Open: %v", err)
	}
}

// Through the SDK's plugin adapter, which owns the Open context: Teardown
// cancels it, stops the listeners, and an Open after Teardown errors.
func TestContract_AdapterTeardownCancelsOpenContext(t *testing.T) {
	cfg, grpcAddr := contractConfig(t, false)
	p := sdk.NewSourcePlugin(NewSource(), pconnector.PluginConfig{}, Connector.NewSpecification().SourceParams)
	ctx := t.Context()
	if _, err := p.Configure(ctx, pconnector.SourceConfigureRequest{Config: cfg}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Open(ctx, pconnector.SourceOpenRequest{}); err != nil {
		t.Fatal(err)
	}
	if c, err := dial(t, grpcAddr); err != nil {
		t.Fatalf("not listening after Open: %v", err)
	} else {
		c.Close()
	}
	done := make(chan error, 1)
	go func() { _, err := p.Teardown(ctx, pconnector.SourceTeardownRequest{}); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Teardown: %v", err)
		}
	case <-time.After(teardownBudget):
		t.Fatalf("Teardown did not return within %s", teardownBudget)
	}
	if c, err := dial(t, grpcAddr); err == nil {
		c.Close()
		t.Fatal("still listening after Teardown")
	}
	if _, err := p.Open(ctx, pconnector.SourceOpenRequest{}); err == nil {
		t.Fatal("Open after Teardown succeeded")
	}
}
