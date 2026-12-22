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
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// A Start that fails after the HTTP server is serving must release it: the
// connector does not keep a Receiver whose Start failed, so Teardown never
// closes it.
func TestStart_FailedGRPCListenReleasesHTTP(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()

	o := validOptions()
	o.Address = busy.Addr().String() // the gRPC listen fails
	r, err := New(o, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err == nil {
		_ = r.Close(t.Context())
		t.Fatal("Start listened on a busy address")
	}
	httpAddr := r.HTTPAddr()
	if httpAddr == "" {
		t.Fatal("the HTTP server was not started before the gRPC listen failed; the test proves nothing")
	}
	if c, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", httpAddr); err == nil {
		c.Close()
		t.Fatalf("the HTTP listener on %s outlived the failed Start", httpAddr)
	}
	buf := make([]byte, 1<<20)
	if st := string(buf[:runtime.Stack(buf, true)]); strings.Contains(st, "http.(*Server).Serve(") {
		t.Fatalf("an HTTP serve goroutine outlived the failed Start:\n%s", st)
	}
}
