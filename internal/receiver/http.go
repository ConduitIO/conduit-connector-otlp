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
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"strconv"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

const (
	compressionLZ4   = "lz4"
	contentTypeProto = "application/x-protobuf"
	contentTypeJSON  = "application/json"
	logsPath         = "/v1/logs"
)

// serveHTTP is the OTLP/HTTP logs endpoint. Every non-success answer is 503
// with Retry-After: the Collector drops data on 400, 413 and 500 (premises O2),
// and it retries 503 for an oversized body too (O14a). That includes a wrong
// path or method, which only a misconfigured sender produces: refusing it
// retryably keeps its data until the configuration is fixed.
func (r *Receiver) serveHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method == http.MethodGet && req.URL.Path == "/" {
		r.healthHTTP(w)
		return
	}
	ctx := req.Context()
	var raw []byte
	defer func() {
		if p := recover(); p != nil {
			r.recoverHTTP(ctx, w, req.Header.Values("Authorization"), raw, p)
		}
	}()
	select {
	case r.httpSlots <- struct{}{}:
		defer func() { <-r.httpSlots }()
	default:
		// Bound memory like maxConcurrentStreams on gRPC, before reading.
		r.refuseHTTP(w, refuse(CodeBusy, "%d requests in progress, at the limit", cap(r.httpSlots)))
		return
	}
	if req.URL.Path != logsPath || req.Method != http.MethodPost {
		r.refuseHTTP(w, refuse(CodeConfigInvalid, "%s %s is not the OTLP logs endpoint (POST %s)", req.Method, req.URL.Path, logsPath))
		return
	}
	limit := r.opts.MaxRequestBytes
	// Read at most the limit: a larger body is refused retryably without
	// reading the rest (O14a), and the sender keeps it.
	read, err := io.ReadAll(io.LimitReader(req.Body, int64(limit)+1))
	if err != nil {
		// Nothing was taken from the sender: refuse retryably.
		r.refuseHTTP(w, refuse(CodeBodyReadFailed, "reading the request body: %v", err))
		return
	}
	raw = read
	// The same refusal as ingest's size check, answered here so the unread
	// rest of the body is not left on a kept-alive connection.
	if len(raw) > limit {
		w.Header().Set("Connection", "close")
		r.refuseHTTP(w, r.tooLarge("http", len(raw)))
		return
	}
	body, decodeErr := r.decompress(req.Header.Get("Content-Encoding"), raw, limit)
	var tooBig *decompressedTooLargeError
	if errors.As(decodeErr, &tooBig) {
		r.refuseHTTP(w, r.tooLarge("http", tooBig.size))
		return
	}
	ctype, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type"))
	decode := decoderFor(ctype, decodeErr)
	if f := r.ingest(req.Context(), "http", req.Header.Values("Authorization"), body, decode); f != nil {
		r.refuseHTTP(w, f)
		return
	}
	r.answerHTTP(w, ctype)
}

// answerHTTP writes the success response in the request's content type.
func (r *Receiver) answerHTTP(w http.ResponseWriter, ctype string) {
	resp := plogotlp.NewExportResponse()
	var out []byte
	var err error
	if ctype == contentTypeJSON {
		out, err = resp.MarshalJSON()
		w.Header().Set("Content-Type", contentTypeJSON)
	} else {
		out, err = resp.MarshalProto()
		w.Header().Set("Content-Type", contentTypeProto)
	}
	if err != nil {
		r.refuseHTTP(w, refuse(CodeConfigInvalid, "encoding the response: %v", err))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

// healthHTTP answers a health check for load balancers and probes: 200
// while the receiver runs, 503 once the source has stopped with a coded error
// (it no longer reads records). It says nothing about any one export.
func (r *Receiver) healthHTTP(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if r.stopped.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "stopped\n")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok\n")
}

// recoverHTTP answers a request whose handling panicked. Never a 500, which
// the sender drops. With the body read, it is kept as one raw record, as on
// gRPC (review B4 on #11); before that, nothing was taken from the sender and
// 503 is safe.
func (r *Receiver) recoverHTTP(ctx context.Context, w http.ResponseWriter, auth []string, raw []byte, p any) {
	f := refuse(CodeHandlerPanic, "the receiver failed on this request")
	if raw != nil {
		f = r.keepPanicked(ctx, "http", auth, raw, p)
	} else {
		r.log.Error().Str("code", CodeHandlerPanic).Interface("panic", p).Msg("HTTP export handler panicked before reading the body, answered 503")
	}
	if f != nil {
		r.refuseHTTP(w, f)
		return
	}
	r.answerHTTP(w, contentTypeProto)
}

// decoderFor picks the decoder by content type. A body the receiver cannot
// decompress or whose content type is not OTLP is kept as a raw record.
func decoderFor(ctype string, decompressErr error) func([]byte) (plogotlp.ExportRequest, error) {
	switch {
	case decompressErr != nil:
		return func([]byte) (plogotlp.ExportRequest, error) { return plogotlp.NewExportRequest(), decompressErr }
	case ctype == contentTypeProto:
		return decodeProto
	case ctype == contentTypeJSON:
		return decodeJSON
	default:
		return func([]byte) (plogotlp.ExportRequest, error) {
			return plogotlp.NewExportRequest(), fmt.Errorf("%w: %q (want %s or %s)", errNotOTLPContentType, ctype, contentTypeProto, contentTypeJSON)
		}
	}
}

var (
	errNotOTLPContentType  = errors.New("content type is not OTLP")
	errUnsupportedEncoding = errors.New("content encoding is not supported (gzip, zstd, snappy, x-snappy-framed, deflate, zlib, lz4 or none)")
)

type decompressedTooLargeError struct{ size int }

func (e *decompressedTooLargeError) Error() string {
	return fmt.Sprintf("decompressed body over %d bytes", e.size)
}

// decompress returns the body to decode. A body it cannot decompress is
// returned raw with the error (kept as a malformed record). The decompressed
// size is capped at the limit as well, so a small compressed body cannot
// expand without bound. The encodings are every one the Collector's otlphttp
// exporter offers (0.167.0: gzip, zstd, snappy, x-snappy-framed, deflate,
// zlib, lz4; fixtures in test/premises/otlphttp-compressions).
func (r *Receiver) decompress(encoding string, raw []byte, limit int) ([]byte, error) {
	var rd io.Reader
	switch encoding {
	case "", "identity":
		return raw, nil
	case compressionGzip:
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return raw, fmt.Errorf("gzip: %w", err)
		}
		rd = zr
	case compressionZstd:
		zr, err := zstd.NewReader(bytes.NewReader(raw), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return raw, fmt.Errorf("zstd: %w", err)
		}
		defer zr.Close()
		rd = zr
	case compressionSnappy:
		return snappyBlock(raw, limit)
	case "x-snappy-framed":
		rd = snappy.NewReader(bytes.NewReader(raw))
	case "deflate", "zlib":
		// Both arrive zlib-wrapped (RFC 1950), as HTTP's deflate should.
		zr, err := zlib.NewReader(bytes.NewReader(raw))
		if err != nil {
			return raw, fmt.Errorf("%s: %w", encoding, err)
		}
		rd = zr
	case compressionLZ4:
		rd = lz4.NewReader(bytes.NewReader(raw))
	default:
		return raw, fmt.Errorf("%w: %q", errUnsupportedEncoding, encoding)
	}
	out, err := io.ReadAll(io.LimitReader(rd, int64(limit)+1))
	if err != nil {
		return raw, fmt.Errorf("%s: %w", encoding, err)
	}
	if len(out) > limit {
		return raw, &decompressedTooLargeError{size: len(out)}
	}
	return out, nil
}

// snappyBlock decodes confighttp's snappy, the block format with no stream
// header, refusing a declared length over the limit before allocating it.
func snappyBlock(raw []byte, limit int) ([]byte, error) {
	n, err := snappy.DecodedLen(raw)
	if err != nil {
		return raw, fmt.Errorf("snappy: %w", err)
	}
	if n > limit {
		return raw, &decompressedTooLargeError{size: n}
	}
	out, err := snappy.Decode(nil, raw)
	if err != nil {
		return raw, fmt.Errorf("snappy: %w", err)
	}
	return out, nil
}

// refuseHTTP answers 503 with Retry-After, the one refusal the sender retries.
func (r *Receiver) refuseHTTP(w http.ResponseWriter, f *refusal) {
	w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(r.opts.RetryDelay.Seconds()))))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	// guard: otlp-http-refusal-503 tests=^TestHTTP_AckTimeoutIs503$ pkgs=./internal/receiver
	w.WriteHeader(http.StatusServiceUnavailable)
	// Only the stable code goes in the body: the message can carry request
	// data (a path, a method), which is not echoed back.
	_, _ = io.WriteString(w, f.code) //nolint:gosec,nolintlint // a stable code; gosec flags it on Go 1.27 and not on the CI toolchain
}

func (r *Receiver) closeHTTP(ctx context.Context) {
	if r.httpSrv == nil {
		return
	}
	_ = r.httpSrv.Shutdown(ctx)
}
