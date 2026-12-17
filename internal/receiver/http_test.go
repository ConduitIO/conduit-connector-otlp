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
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

type httpResult struct {
	status     int
	retryAfter string
	ctype      string
	body       string
}

func (h *harness) post(t *testing.T, path, ctype, encoding string, body []byte, hdr map[string]string) httpResult {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+h.r.HTTPAddr()+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return httpResult{resp.StatusCode, resp.Header.Get("Retry-After"), resp.Header.Get("Content-Type"), string(b)}
}

func protoBody(t *testing.T, n, pad int) []byte {
	t.Helper()
	b, err := logs(n, pad).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(b)
	_ = zw.Close()
	return buf.Bytes()
}

// want503 checks the one refusal HTTP sends: 503 with Retry-After and the code.
func want503(t *testing.T, r httpResult, code string) {
	t.Helper()
	if r.status != http.StatusServiceUnavailable || r.retryAfter == "" || !strings.Contains(r.body, code) {
		t.Fatalf("want 503 %s with Retry-After, got %d %q %q", code, r.status, r.retryAfter, r.body)
	}
}

func TestHTTP_ProtobufAnsweredAfterAck(t *testing.T) {
	h := newHarness(t, false, nil)
	done := make(chan httpResult, 1)
	go func() { done <- h.post(t, logsPath, contentTypeProto, "", protoBody(t, 3, 1), nil) }()
	eventually(t, "3 records read", func() bool { return len(h.records()) == 3 })
	select {
	case r := <-done:
		t.Fatalf("answered %d before any ack", r.status)
	case <-time.After(300 * time.Millisecond):
	}
	h.ackAll()
	r := <-done
	if r.status != http.StatusOK || r.ctype != contentTypeProto {
		t.Fatalf("got %+v", r)
	}
	if h.records()[0].Metadata[MetaTransport] != "http" {
		t.Fatal("transport metadata")
	}
}

func TestHTTP_JSONAndGzip(t *testing.T) {
	h := newHarness(t, true, nil)
	js, err := logs(2, 1).MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	r := h.post(t, logsPath, contentTypeJSON+"; charset=utf-8", "gzip", gz(t, js), nil)
	if r.status != http.StatusOK || r.ctype != contentTypeJSON {
		t.Fatalf("got %+v", r)
	}
	if err := plogotlp.NewExportResponse().UnmarshalJSON([]byte(r.body)); err != nil {
		t.Fatalf("response is not an OTLP/JSON ExportLogsServiceResponse: %v", err)
	}
	if n := len(h.records()); n != 2 {
		t.Fatalf("%d records", n)
	}
}

func TestHTTP_AckTimeoutIs503(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.AckTimeout = 200 * time.Millisecond })
	want503(t, h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), nil), CodeAckTimeout)
	h.ackAll()
}

// O14a: a body over maxRequestBytes is 503, never 413, and no record enters.
func TestHTTP_OversizedBodyIs503(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 1000 })
	want503(t, h.post(t, logsPath, contentTypeProto, "", protoBody(t, 20, 200), nil), CodeRequestTooLarge)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records from a refused body", n)
	}
}

// A small gzip body that expands past maxRequestBytes is refused, not read whole.
func TestHTTP_GzipBombIs503(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.MaxRequestBytes = 4000 })
	bomb := gz(t, protoBody(t, 100, 1000)) // about 100 KB decompressed, under 4 KB compressed
	if len(bomb) > 4000 {
		t.Fatalf("test setup: compressed body is %d bytes", len(bomb))
	}
	want503(t, h.post(t, logsPath, contentTypeProto, "gzip", bomb, nil), CodeRequestTooLarge)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records from a refused body", n)
	}
}

// Undecodable bodies are kept as raw records and answered 200 after the ack.
func TestHTTP_MalformedBodiesAreKept(t *testing.T) {
	h := newHarness(t, true, nil)
	cases := []struct {
		name, ctype, enc string
		body             []byte
	}{
		{"junk protobuf", contentTypeProto, "", []byte{0xff, 0xff, 0xff, 0x0f, 0x01}},
		{"invalid JSON", contentTypeJSON, "", []byte("{not json")},
		{"broken gzip", contentTypeProto, "gzip", []byte("not gzip at all")},
		{"unknown content type", "text/plain", "", []byte("a log line")},
		{"unknown encoding", contentTypeProto, "br", []byte{1, 2, 3}},
	}
	for i, c := range cases {
		r := h.post(t, logsPath, c.ctype, c.enc, c.body, nil)
		if r.status != http.StatusOK {
			t.Fatalf("%s: got %+v", c.name, r)
		}
		recs := h.records()
		if len(recs) != i+1 {
			t.Fatalf("%s: %d records", c.name, len(recs))
		}
		got := recs[i]
		if got.Metadata[MetaMalformed] != metaTrue || !bytes.Equal(got.Payload.After.Bytes(), c.body) {
			t.Fatalf("%s: record %v %q", c.name, got.Metadata, got.Payload.After.Bytes())
		}
	}
}

func TestHTTP_UnauthenticatedIs503(t *testing.T) {
	h := newHarness(t, true, func(o *Options) { o.AllowUnauthenticated = false; o.BearerTokens = []string{"tok"} })
	want503(t, h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), nil), CodeAuthRejected)
	want503(t, h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), map[string]string{"Authorization": "Bearer nope"}), CodeAuthRejected)
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records", n)
	}
	if r := h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), map[string]string{"Authorization": "Bearer tok"}); r.status != http.StatusOK {
		t.Fatalf("got %+v", r)
	}
}

// A misconfigured sender (wrong path or method) is refused retryably, so its
// data waits until the configuration is fixed.
func TestHTTP_WrongPathOrMethodIs503(t *testing.T) {
	h := newHarness(t, true, nil)
	want503(t, h.post(t, "/v1/traces", contentTypeProto, "", protoBody(t, 1, 1), nil), CodeConfigInvalid)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+h.r.HTTPAddr()+logsPath, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET answered %d", resp.StatusCode)
	}
}

func TestHTTP_ConcurrencyLimitIs503(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.MaxConcurrentStreams = 1 })
	first := make(chan httpResult, 1)
	go func() { first <- h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), nil) }()
	eventually(t, "first request in progress", func() bool { return len(h.records()) == 1 })
	want503(t, h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), nil), CodeBusy)
	h.ackAll()
	if r := <-first; r.status != http.StatusOK {
		t.Fatalf("got %+v", r)
	}
}

func TestHTTP_CloseAnswers503(t *testing.T) {
	h := newHarness(t, false, func(o *Options) { o.AckTimeout = 5 * time.Second })
	done := make(chan httpResult, 1)
	go func() { done <- h.post(t, logsPath, contentTypeProto, "", protoBody(t, 1, 1), nil) }()
	eventually(t, "record read", func() bool { return len(h.records()) == 1 })
	go func() { _ = h.r.Close(context.Background()) }()
	want503(t, <-done, CodeAckTimeout)
}

// Review B4 on #11, HTTP side: a request that panics every time is kept once
// as a raw record with its bytes as received and answered 200 after its ack.
func TestHTTP_PanicKeepsTheBytesOnce(t *testing.T) {
	h := newHarness(t, true, nil)
	h.r.now = func() time.Time { panic("boom") }
	body := gz(t, protoBody(t, 3, 1))
	r := h.post(t, logsPath, contentTypeProto, "gzip", body, nil)
	if r.status != http.StatusOK {
		t.Fatalf("got %+v", r)
	}
	recs := h.records()
	if len(recs) != 1 || recs[0].Metadata[MetaHandlerPanic] != metaTrue || !bytes.Equal(recs[0].Payload.After.Bytes(), body) {
		t.Fatalf("records %v", recs)
	}
}

// Every compression the Collector's otlphttp exporter offers decodes
// (test/premises/otlphttp-compressions).
func TestHTTP_EveryCollectorCompressionDecodes(t *testing.T) {
	plain := protoBody(t, 4, 50)
	enc := map[string]func() []byte{
		"gzip": func() []byte { return gz(t, plain) },
		"zstd": func() []byte {
			e, _ := zstd.NewWriter(nil)
			return e.EncodeAll(plain, nil)
		},
		"snappy": func() []byte { return snappy.Encode(nil, plain) },
		"x-snappy-framed": func() []byte {
			var b bytes.Buffer
			w := snappy.NewBufferedWriter(&b)
			_, _ = w.Write(plain)
			_ = w.Close()
			return b.Bytes()
		},
		"deflate": func() []byte { return zl(plain) },
		"zlib":    func() []byte { return zl(plain) },
		"lz4": func() []byte {
			var b bytes.Buffer
			w := lz4.NewWriter(&b)
			_, _ = w.Write(plain)
			_ = w.Close()
			return b.Bytes()
		},
		"": func() []byte { return plain },
	}
	for name, f := range enc {
		t.Run("encoding "+name, func(t *testing.T) {
			h := newHarness(t, true, nil)
			r := h.post(t, logsPath, contentTypeProto, name, f(), nil)
			if r.status != http.StatusOK {
				t.Fatalf("got %+v", r)
			}
			recs := h.records()
			if len(recs) != 4 || recs[0].Metadata[MetaMalformed] == metaTrue {
				t.Fatalf("%d records, first %v", len(recs), recs[0].Metadata)
			}
		})
	}
}

func zl(b []byte) []byte {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}

func TestHTTP_HealthCheck(t *testing.T) {
	h := newHarness(t, true, nil)
	health := func() int {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+h.r.HTTPAddr()+"/", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if c := health(); c != http.StatusOK {
		t.Fatalf("GET / answered %d while running", c)
	}
	h.r.stop(errf(CodeRequestOverHardCap, "", "", "test stop"))
	if c := health(); c != http.StatusServiceUnavailable {
		t.Fatalf("GET / answered %d after the source stopped", c)
	}
}

// A body that cannot be read (the client went away mid-body) is refused with
// its own code, and nothing is enqueued.
func TestHTTP_BodyReadErrorHasItsOwnCode(t *testing.T) {
	h := newHarness(t, true, nil)
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, logsPath, iotest.ErrReader(errors.New("connection reset")))
	r.Header.Set("Content-Type", contentTypeProto)
	w := httptest.NewRecorder()
	h.r.serveHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), CodeBodyReadFailed) || w.Header().Get("Retry-After") == "" {
		t.Fatalf("got %d %q", w.Code, w.Body.String())
	}
	if n := len(h.records()); n != 0 {
		t.Fatalf("%d records", n)
	}
}
