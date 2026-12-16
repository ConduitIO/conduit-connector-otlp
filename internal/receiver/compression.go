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
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"sync/atomic"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/encoding"
)

// gRPC decompression. The library answers INTERNAL when a registered
// decompressor fails and UNIMPLEMENTED for an encoding it does not know, both
// before the handler runs, and the Collector drops data on both (review B1 on
// #11). So:
//
//   - every compression the Collector's otlp_grpc exporter offers is
//     registered (gzip, zstd, snappy; verified against Collector 0.167.0), and
//   - each decompressor never fails: a body it cannot decompress is passed to
//     the handler as a marked raw body, which keeps it as a malformed record
//     (DeVaris, 2026-12-15) and answers after its ack. The library therefore
//     never answers INTERNAL for a decompression failure.
//
// Anything the library still refuses before the handler stops the source with
// a coded error (stats handler, receiver.go).

// rawMarker prefixes a body that could not be decompressed. It is random per
// process, so a real decompressed request cannot carry it.
var rawMarker = func() []byte {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}()

// lenientCompressor wraps a compression so Decompress never fails.
type lenientCompressor struct {
	name       string
	compress   func(w io.Writer) (io.WriteCloser, error)
	decompress func(raw []byte) ([]byte, error)
}

func (c lenientCompressor) Name() string { return c.name }

func (c lenientCompressor) Compress(w io.Writer) (io.WriteCloser, error) { return c.compress(w) }

// Decompress reads the whole compressed body (bounded by the transport's
// flow control and the hard cap on the result), decompresses it, and on
// failure returns the marked raw body instead of an error.
func (c lenientCompressor) Decompress(r io.Reader) (io.Reader, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("reading the %s body: %w", c.name, err)
	}
	out, err := c.decompress(raw)
	// guard: otlp-undecompressable-kept tests=^TestCompression_UndecompressableBodyIsKept$ pkgs=./internal/receiver
	if err != nil {
		return bytes.NewReader(markRaw(c.name, err, raw)), nil
	}
	return bytes.NewReader(out), nil
}

// markRaw encodes marker | len(message) | message | raw.
func markRaw(name string, err error, raw []byte) []byte {
	msg := []byte(fmt.Sprintf("%s: %v", name, err))
	out := make([]byte, 0, len(rawMarker)+4+len(msg)+len(raw))
	out = append(out, rawMarker...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(msg))) //nolint:gosec // a short error message
	out = append(out, msg...)
	return append(out, raw...)
}

// unmarkRaw returns the raw body and the decompression error if body is marked.
func unmarkRaw(body []byte) ([]byte, string, bool) {
	if !bytes.HasPrefix(body, rawMarker) || len(body) < len(rawMarker)+4 {
		return nil, "", false
	}
	rest := body[len(rawMarker):]
	n := int(binary.BigEndian.Uint32(rest))
	if len(rest) < 4+n {
		return nil, "", false
	}
	return rest[4+n:], string(rest[4 : 4+n]), true
}

// maxDecompressed bounds what a decompressor produces: the hard cap plus
// one byte, so the library sees an oversized result and refuses it (the hard
// cap stop) without a small compressed body expanding without bound. Set by
// Start.
var maxDecompressed = func() *atomic.Int64 {
	var v atomic.Int64
	v.Store(256<<20 + 1)
	return &v
}()

// Compression names the Collector's otlp_grpc exporter offers.
const (
	compressionGzip   = "gzip"
	compressionZstd   = "zstd"
	compressionSnappy = "snappy"
)

func readLimited(r io.Reader) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, maxDecompressed.Load())) //nolint:wrapcheck // wrapped by markRaw
}

// Compressors must be registered at init time (grpc encoding registry).
//
//nolint:gochecknoinits // the gRPC registry requires it
func init() {
	// Registration replaces grpc-go's gzip compressor with the lenient one.
	encoding.RegisterCompressor(lenientCompressor{
		name: compressionGzip,
		compress: func(w io.Writer) (io.WriteCloser, error) {
			return gzip.NewWriter(w), nil
		},
		decompress: func(raw []byte) ([]byte, error) {
			zr, err := gzip.NewReader(bytes.NewReader(raw))
			if err != nil {
				return nil, err //nolint:wrapcheck // wrapped by markRaw
			}
			return readLimited(zr)
		},
	})
	encoding.RegisterCompressor(lenientCompressor{
		name: compressionZstd,
		compress: func(w io.Writer) (io.WriteCloser, error) {
			return zstd.NewWriter(w)
		},
		decompress: func(raw []byte) ([]byte, error) {
			zr, err := zstd.NewReader(bytes.NewReader(raw), zstd.WithDecoderConcurrency(1))
			if err != nil {
				return nil, err //nolint:wrapcheck // wrapped by markRaw
			}
			defer zr.Close()
			return readLimited(zr)
		},
	})
	encoding.RegisterCompressor(lenientCompressor{
		name: compressionSnappy,
		compress: func(w io.Writer) (io.WriteCloser, error) {
			return snappy.NewBufferedWriter(w), nil
		},
		decompress: func(raw []byte) ([]byte, error) {
			return readLimited(snappy.NewReader(bytes.NewReader(raw)))
		},
	})
}
