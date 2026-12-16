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
	"fmt"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-otlp/internal/receiver"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Source is the OTLP logs receiver (security data connectors design, section
// 1d). An export is answered only after Conduit acknowledged every record of
// it, so the sender's queue and retry window cover a Conduit outage.
type Source struct {
	sdk.UnimplementedSource

	config SourceConfig
	recv   *receiver.Receiver
}

// SourceConfig configures the receiver.
type SourceConfig struct {
	sdk.DefaultSourceMiddleware

	// Address is the gRPC listen address (host:port). OTLP/gRPC uses 4317.
	Address string `json:"address" default:"127.0.0.1:4317"`
	// HTTPAddress is the OTLP/HTTP listen address (host:port; POST
	// /v1/logs, protobuf or OTLP/JSON, gzip or not). OTLP/HTTP uses 4318.
	// `none` turns HTTP intake off.
	HTTPAddress string `json:"http.address" default:"127.0.0.1:4318"`

	// AuthBearerTokens are the accepted bearer tokens (`authorization: Bearer
	// <token>`). Several allow rotation. Required unless allowUnauthenticated
	// is set on a loopback address. A request without a valid token is
	// answered UNAVAILABLE, not UNAUTHENTICATED, because a Collector drops
	// data on UNAUTHENTICATED.
	AuthBearerTokens []string `json:"auth.bearer.tokens"`
	// AllowUnauthenticated accepts requests without a token. Only on a
	// loopback address.
	AllowUnauthenticated bool `json:"allowUnauthenticated"`
	// TLSCertFile and TLSKeyFile enable TLS (both or neither).
	TLSCertFile string `json:"tls.certFile"`
	// TLSKeyFile is the TLS private key file.
	TLSKeyFile string `json:"tls.keyFile"`

	// SenderProfile declares what sends to this receiver:
	// `collector-persistent-queue` (an OpenTelemetry Collector whose
	// sending_queue has storage, admitted), `collector-memory-queue` or
	// `sdk` (refused unless sender.allowVolatileQueue is set: they lose
	// undelivered data on restart).
	SenderProfile string `json:"sender.profile" validate:"required"`
	// SenderExportTimeout is the sender's exporter timeout (the Collector's
	// `timeout`, 5s by default). ackTimeout must be below it.
	SenderExportTimeout time.Duration `json:"sender.exportTimeout" default:"5s"`
	// SenderRetryWindow is the Collector's retry_on_failure.max_elapsed_time:
	// a duration, or `unlimited` for max_elapsed_time: 0 (retry forever).
	// The Collector deletes a queued item when it runs out, persistent queue
	// or not, so it must be `unlimited` or at least minSenderRetryWindow.
	// `0` is refused. Its default, 5m, is refused.
	SenderRetryWindow string `json:"sender.retryWindow"`
	// MinSenderRetryWindow is the shortest retry window accepted (floor 15m).
	MinSenderRetryWindow time.Duration `json:"minSenderRetryWindow" default:"1h"`
	// SenderAllowVolatileQueue admits a sender that keeps undelivered data in
	// memory (collector-memory-queue, sdk). That data is lost when the sender
	// restarts or gives up.
	SenderAllowVolatileQueue bool `json:"sender.allowVolatileQueue"`
	// AckTimeout is how long an export waits for its records to be
	// acknowledged before it is answered UNAVAILABLE (the records stay in
	// flight; the sender's retry may duplicate them). Zero takes half of
	// sender.exportTimeout.
	AckTimeout time.Duration `json:"ackTimeout"`

	// MaxRequestBytes is the largest request accepted (decompressed). A
	// larger one is answered UNAVAILABLE with otlp.request_too_large; the
	// sender keeps it and retries, so raising this within the sender's retry
	// window loses nothing.
	MaxRequestBytes int `json:"maxRequestBytes" default:"67108864"`
	// MaxRequestHardCap is the gRPC library's limit, at least
	// maxRequestBytes. A request over it is refused by the library before the
	// receiver sees it; the sender drops it, and the source stops with
	// otlp.request_over_hard_cap.
	MaxRequestHardCap int `json:"maxRequestHardCap" default:"268435456"`
	// MaxConcurrentStreams bounds the requests read at once, and so memory
	// (about 4.5 times the request size each).
	MaxConcurrentStreams int `json:"maxConcurrentStreams" default:"4"`
	// MaxPendingRecords bounds the records waiting for acknowledgment. A
	// request that does not fit is answered UNAVAILABLE.
	MaxPendingRecords int `json:"maxPendingRecords" default:"100000"`
	// MaxPendingBytes bounds the payload bytes waiting for acknowledgment.
	MaxPendingBytes int `json:"maxPendingBytes" default:"536870912"`

	// PayloadFormat is how each record's payload encodes its LogRecord with
	// its resource and scope: `otlp-json` (exact by the OTLP/JSON rules) or
	// `otlp-proto`. A record with a string that is not valid UTF-8 is always
	// `otlp-proto` (metadata otlp.invalid_utf8).
	PayloadFormat string `json:"payload.format" default:"otlp-json" validate:"inclusion=otlp-json|otlp-proto"`
}

func (c *SourceConfig) options() receiver.Options {
	streams := uint32(0)
	if c.MaxConcurrentStreams > 0 {
		streams = uint32(c.MaxConcurrentStreams) //nolint:gosec // checked positive
	}
	return receiver.Options{
		Address: c.Address, HTTPAddress: c.httpAddress(), BearerTokens: c.AuthBearerTokens, AllowUnauthenticated: c.AllowUnauthenticated,
		TLSCertFile: c.TLSCertFile, TLSKeyFile: c.TLSKeyFile,
		SenderProfile: c.SenderProfile, SenderExportTimeout: c.SenderExportTimeout, SenderRetryWindow: c.SenderRetryWindow,
		MinSenderRetryWindow: c.MinSenderRetryWindow, AllowVolatileQueue: c.SenderAllowVolatileQueue, AckTimeout: c.AckTimeout,
		MaxRequestBytes: c.MaxRequestBytes, MaxRequestHardCap: c.MaxRequestHardCap, MaxConcurrentStreams: streams,
		MaxPendingRecords: c.MaxPendingRecords, MaxPendingBytes: c.MaxPendingBytes, PayloadFormat: c.PayloadFormat,
	}
}

func (c *SourceConfig) httpAddress() string {
	if c.HTTPAddress == "none" {
		return ""
	}
	return c.HTTPAddress
}

// Validate refuses a configuration the receiver would not open with.
func (c *SourceConfig) Validate(ctx context.Context) error {
	if err := c.DefaultSourceMiddleware.Validate(ctx); err != nil {
		return fmt.Errorf("validating middleware: %w", err)
	}
	opts := c.options()
	if _, err := opts.Validate(); err != nil {
		return fmt.Errorf("validating the otlp source: %w", err)
	}
	return nil
}

// NewSource returns the source wrapped in the default middleware.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source's configuration.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open starts listening. The position is ignored: replay is the sender's job.
func (s *Source) Open(ctx context.Context, _ opencdc.Position) error {
	r, err := receiver.New(s.config.options(), *sdk.Logger(ctx))
	if err != nil {
		return fmt.Errorf("opening the otlp source: %w", err)
	}
	if err := r.Start(ctx); err != nil {
		return fmt.Errorf("opening the otlp source: %w", err)
	}
	s.recv = r
	return nil
}

// ReadN returns received records. It fails with otlp.request_over_hard_cap
// after the gRPC library refused a request the sender then dropped.
func (s *Source) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	recs, err := s.recv.Read(ctx, n)
	if err != nil {
		return nil, fmt.Errorf("reading from the otlp receiver: %w", err)
	}
	return recs, nil
}

// Ack releases a record; the export that carried it is answered once all its
// records are acknowledged.
func (s *Source) Ack(_ context.Context, pos opencdc.Position) error {
	if err := s.recv.Ack(pos); err != nil {
		return fmt.Errorf("acknowledging: %w", err)
	}
	return nil
}

// Teardown answers every open export UNAVAILABLE and stops listening.
func (s *Source) Teardown(ctx context.Context) error {
	if s.recv == nil {
		return nil
	}
	if err := s.recv.Close(ctx); err != nil {
		return fmt.Errorf("closing the otlp receiver: %w", err)
	}
	return nil
}
