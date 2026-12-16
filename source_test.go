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
	"strings"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func configure(t *testing.T, cfg map[string]string) (*Source, error) {
	t.Helper()
	s := &Source{}
	err := sdk.Util.ParseConfig(context.Background(), cfg, s.Config(), Connector.NewSpecification().SourceParams)
	if err == nil {
		err = s.config.Validate(context.Background())
	}
	return s, err
}

func TestSource_TeardownWithoutOpen(t *testing.T) {
	if err := NewSource().Teardown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestSource_ConfigRefusals(t *testing.T) {
	base := map[string]string{"sender.profile": "collector-persistent-queue", "sender.retryWindow": "unlimited", "allowUnauthenticated": "true"}
	for name, tc := range map[string]struct {
		set  map[string]string
		code string
	}{
		"collector default retry window": {map[string]string{"sender.retryWindow": "5m"}, "otlp.sender_cannot_replay"},
		"sdk sender":                     {map[string]string{"sender.profile": "sdk"}, "otlp.sender_cannot_replay"},
		"ack timeout over export":        {map[string]string{"ackTimeout": "6s"}, "otlp.ack_timeout_exceeds_deadline"},
		"off loopback without auth":      {map[string]string{"address": "0.0.0.0:4317"}, "otlp.auth_required"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := map[string]string{}
			for k, v := range base {
				cfg[k] = v
			}
			for k, v := range tc.set {
				cfg[k] = v
			}
			_, err := configure(t, cfg)
			if err == nil || !strings.Contains(err.Error(), tc.code) {
				t.Fatalf("want %s, got %v", tc.code, err)
			}
		})
	}
	if _, err := configure(t, map[string]string{"sender.retryWindow": "unlimited", "allowUnauthenticated": "true"}); err == nil {
		t.Fatal("a missing sender.profile was accepted")
	}
}

// End to end through the Source: an export is answered after Ack.
func TestSource_ExportAnsweredAfterAck(t *testing.T) {
	s, err := configure(t, map[string]string{
		"address": "127.0.0.1:0", "http.address": "127.0.0.1:0", "allowUnauthenticated": "true",
		"sender.profile": "collector-persistent-queue", "sender.retryWindow": "unlimited",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Open(ctx, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Teardown(ctx) })
	conn, err := grpc.NewClient(s.recv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	done := make(chan error, 1)
	go func() {
		_, err := plogotlp.NewGRPCClient(conn).Export(ctx, plogotlp.NewExportRequestFromLogs(ld))
		done <- err
	}()
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	recs, err := s.ReadN(rctx, 10)
	if err != nil || len(recs) != 1 {
		t.Fatalf("read %d records: %v", len(recs), err)
	}
	select {
	case err := <-done:
		t.Fatalf("answered before Ack: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := s.Ack(ctx, recs[0].Position); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
