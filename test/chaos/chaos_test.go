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

// Package chaos kills the receiver with SIGKILL, and the Collector feeding
// it, while records flow, and checks that every record a client handed to
// the Collector reaches the pipeline at least once. Run with `make
// test-chaos` (needs Docker); skipped otherwise.
package chaos

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	otlp "github.com/conduitio/conduit-connector-otlp"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	total       = 3000
	batch       = 50
	collectorIn = "127.0.0.1:47527"
	health      = "http://127.0.0.1:47528/"
)

func compose(t *testing.T, config string, args ...string) {
	t.Helper()
	dir, _ := filepath.Abs(".")
	cmd := exec.CommandContext(context.Background(), "docker", append([]string{"compose", "-p", "otlp-chaos", "-f", filepath.Join(dir, "docker-compose.yml")}, args...)...)
	cmd.Env = append(os.Environ(), "OTLP_CHAOS_CONFIG="+config)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker compose %v: %v\n%s", args, err, out)
	}
}

func waitHealthy(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(time.Second) {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, health, nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
	}
	t.Fatal("collector not healthy")
}

// TestChaos_KillReceiverAndCollector: for each Collector exporter setting
// (otlp_grpc with gzip, zstd and snappy, the compressions Collector 0.167.0
// offers besides none, and otlphttp with every compression it offers), a client sends 3000 sequence-numbered
// records to a Collector with a persistent queue and max_elapsed_time 0. The
// receiver (a child process running the Source and a durable "destination"
// that fsyncs each record before acking it) is SIGKILLed mid-stream and
// restarted, and so is the Collector. Every record must arrive at least once.
func TestChaos_KillReceiverAndCollector(t *testing.T) {
	if os.Getenv("OTLP_CHAOS") != "1" {
		t.Skip("set OTLP_CHAOS=1 (make test-chaos); needs Docker")
	}
	for _, transport := range []struct{ name, config string }{
		{"grpc", "collector.yaml"},
		{"grpc-zstd", "collector-zstd.yaml"},
		{"grpc-snappy", "collector-snappy.yaml"},
		{"http", "collector-http.yaml"},
		{"http-zstd", "collector-http-zstd.yaml"},
		{"http-snappy", "collector-http-snappy.yaml"},
		{"http-x-snappy-framed", "collector-http-x-snappy-framed.yaml"},
		{"http-deflate", "collector-http-deflate.yaml"},
		{"http-zlib", "collector-http-zlib.yaml"},
		{"http-lz4", "collector-http-lz4.yaml"},
	} {
		t.Run(transport.name, func(t *testing.T) { chaosRun(t, transport.config) })
	}
}

func chaosRun(t *testing.T, config string) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "written")
	compose(t, config, "up", "-d", "--force-recreate")
	t.Cleanup(func() { compose(t, config, "down", "-v") })
	waitHealthy(t)

	child := startChild(t, out)
	genDone := make(chan error, 1)
	go func() { genDone <- generate() }()

	waitLines(t, out, 500)
	t.Logf("SIGKILL receiver after %d records written", len(readSeqs(t, out)))
	_ = child.Process.Signal(syscall.SIGKILL)
	_ = child.Wait()
	time.Sleep(2 * time.Second) // the Collector retries against a closed port
	child = startChild(t, out)
	t.Cleanup(func() { _ = child.Process.Signal(syscall.SIGKILL); _ = child.Wait() })

	waitLines(t, out, 1500)
	t.Logf("SIGKILL collector after %d records written", len(readSeqs(t, out)))
	cmd := exec.CommandContext(context.Background(), "docker", "kill", "-s", "KILL", "otlp-chaos-collector-1")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker kill: %v %s", err, b)
	}
	compose(t, config, "start")
	waitHealthy(t)

	if err := <-genDone; err != nil {
		t.Fatalf("generator: %v", err)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		seqs := readSeqs(t, out)
		missing := 0
		for i := 0; i < total; i++ {
			if seqs[i] == 0 {
				missing++
			}
		}
		if missing == 0 {
			dups := 0
			for _, c := range seqs {
				if c > 1 {
					dups++
				}
			}
			t.Logf("all %d records delivered; %d delivered more than once", total, dups)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d records never reached the pipeline", missing, total)
		}
		time.Sleep(time.Second)
	}
}

// generate sends the records to the Collector, retrying a refused request (a
// Collector being restarted), as a client with its own durable source would.
func generate() error {
	conn, err := grpc.NewClient(collectorIn, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	c := plogotlp.NewGRPCClient(conn)
	for start := 0; start < total; start += batch {
		ld := plog.NewLogs()
		sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		for i := start; i < start+batch; i++ {
			lr := sl.LogRecords().AppendEmpty()
			lr.Body().SetStr("chaos")
			lr.Attributes().PutInt("seq", int64(i))
		}
		for attempt := 0; ; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := c.Export(ctx, plogotlp.NewExportRequestFromLogs(ld))
			cancel()
			if err == nil {
				break
			}
			if attempt > 120 {
				return fmt.Errorf("batch at %d: %w", start, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

func startChild(t *testing.T, out string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestChaosHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), "OTLP_CHAOS_HELPER=1", "OTLP_CHAOS_OUT="+out)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func waitLines(t *testing.T, out string, n int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if len(readSeqs(t, out)) >= n {
			return
		}
	}
	t.Fatalf("fewer than %d records written", n)
}

// readSeqs counts how often each seq was written. A torn last line (killed
// mid-write) is not counted.
func readSeqs(t *testing.T, out string) map[int]int {
	t.Helper()
	f, err := os.Open(out)
	if errors.Is(err, os.ErrNotExist) {
		return map[int]int{}
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seqs := map[int]int{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasSuffix(line, ";") {
			continue
		}
		if n, err := strconv.Atoi(strings.TrimSuffix(line, ";")); err == nil {
			seqs[n]++
		}
	}
	return seqs
}

// TestChaosHelper is the process the chaos test kills: the Source on
// 0.0.0.0:47517 (gRPC) and 0.0.0.0:47518 (HTTP); the Collector in Docker
// connects through the host gateway,
// and a destination that appends each record's seq with fsync before acking
// it, as a durable destination would. It is slow on purpose: a backlog of
// unacknowledged records is what an early success would lose.
func TestChaosHelper(t *testing.T) {
	if os.Getenv("OTLP_CHAOS_HELPER") != "1" {
		t.Skip("helper process only")
	}
	ctx := context.Background()
	src := otlp.Connector.NewSource()
	cfg := map[string]string{
		"address": "0.0.0.0:47517", "http.address": "0.0.0.0:47518", "auth.bearer.tokens": "chaos-token",
		"sender.profile": "collector-persistent-queue", "sender.retryWindow": "unlimited",
		"sender.exportTimeout": "5s",
	}
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), otlp.Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	if err := src.Open(ctx, nil); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(os.Getenv("OTLP_CHAOS_OUT"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	for {
		recs, err := src.ReadN(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		// A slow destination, so records are in flight (read, not yet
		// acked, or still queued in the receiver) whenever the kill lands.
		time.Sleep(30 * time.Millisecond)
		var b strings.Builder
		for _, r := range recs {
			b.WriteString(strconv.Itoa(seqOf(t, r.Payload.After.Bytes())) + ";\n")
		}
		if _, err := f.WriteString(b.String()); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			if err := src.Ack(ctx, r.Position); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func seqOf(t *testing.T, payload []byte) int {
	t.Helper()
	ld, err := (&plog.JSONUnmarshaler{}).UnmarshalLogs(payload)
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	v, _ := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().Get("seq")
	return int(v.Int())
}
