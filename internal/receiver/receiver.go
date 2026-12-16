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

// Package receiver is the OTLP logs receiver over gRPC (security data
// connectors design, section 1d, and its OTLP premises addendum, O1 to O17).
//
// # Invariants
//
//   - Invariant 1: an export is answered with success only after Source.Ack
//     for every record of it. The sender deletes the data on success.
//   - Every other answer is UNAVAILABLE with RetryInfo: ack timeout, the
//     caller's deadline, back-pressure, shutdown, a request over
//     maxRequestBytes, a failed authentication. The Collector drops data on
//     INVALID_ARGUMENT, bare RESOURCE_EXHAUSTED, UNAUTHENTICATED and partial
//     success (premises O2 to O4), so none of them is ever sent, and partial
//     success is never used.
//   - A request over maxRequestHardCap is refused by the gRPC library before
//     the receiver runs, and the sender drops it. The receiver detects it and
//     stops the source with otlp.request_over_hard_cap (DeVaris, 2026-12-15).
//   - A body that is not an OTLP request is kept as one raw record.
//
// # Relationships
//
// The connector's Source opens a Receiver, reads its records and passes
// Source.Ack to it. Decoding uses the Collector's pdata, which keeps invalid
// UTF-8 that strict protobuf decoding rejects (O9).
package receiver

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Receiver serves OTLP logs over gRPC.
type Receiver struct {
	opts       Options
	ackTimeout time.Duration
	log        zerolog.Logger
	ledger     *ledger
	srv        *grpc.Server
	lis        net.Listener
	now        func() time.Time

	shutdown  chan struct{}
	closeOnce sync.Once
	fatalOnce sync.Once
	fatal     chan error
	fatalErr  error
	wg        sync.WaitGroup
}

// New validates opts and returns a Receiver that is not listening yet.
func New(opts Options, log zerolog.Logger) (*Receiver, error) {
	ackTimeout, err := opts.Validate()
	if err != nil {
		return nil, err
	}
	if opts.RetryDelay <= 0 {
		opts.RetryDelay = time.Second
	}
	return &Receiver{
		opts: opts, ackTimeout: ackTimeout, log: log,
		ledger:   newLedger(opts.MaxPendingRecords, opts.MaxPendingBytes),
		now:      time.Now,
		shutdown: make(chan struct{}), fatal: make(chan error),
	}, nil
}

// Start listens and serves.
func (r *Receiver) Start(ctx context.Context) error {
	maxDecompressed.Store(int64(r.opts.MaxRequestHardCap) + 1)
	sopts := []grpc.ServerOption{
		// The library's limit is the hard cap only; the receiver decides
		// maxRequestBytes itself so it can answer retryably (O14, O3').
		grpc.MaxRecvMsgSize(r.opts.MaxRequestHardCap),
		grpc.MaxConcurrentStreams(r.opts.MaxConcurrentStreams),
		grpc.ForceServerCodecV2(rawCodec{}),
		grpc.StatsHandler(hardCapStats{r: r}),
	}
	if r.opts.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(r.opts.TLSCertFile, r.opts.TLSKeyFile)
		if err != nil {
			return errf(CodeConfigInvalid, "tls.certFile", "check the certificate and key files", "loading TLS key pair: %v", err)
		}
		sopts = append(sopts, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})))
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", r.opts.Address)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", r.opts.Address, err)
	}
	r.lis = lis
	r.srv = grpc.NewServer(sopts...)
	r.srv.RegisterService(&serviceDesc, r)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		_ = r.srv.Serve(lis)
	}()
	r.log.Info().Str("address", lis.Addr().String()).Str("sender_profile", r.opts.SenderProfile).
		Dur("ack_timeout", r.ackTimeout).Int("max_request_bytes", r.opts.MaxRequestBytes).
		Int("max_request_hard_cap", r.opts.MaxRequestHardCap).Msg("otlp receiver listening")
	if r.opts.AllowVolatileQueue && r.opts.SenderProfile != ProfileCollectorPersistentQueue {
		r.log.Warn().Str("sender_profile", r.opts.SenderProfile).
			Msg("sender.allowVolatileQueue is set: the sender keeps undelivered data in memory and loses it on restart or after its export timeout")
	}
	return nil
}

// Addr is the address the receiver listens on (after Start).
func (r *Receiver) Addr() string { return r.lis.Addr().String() }

// Read returns up to n records, blocking until at least one is available,
// the receiver stopped with a fatal error, or ctx ends.
func (r *Receiver) Read(ctx context.Context, n int) ([]opencdc.Record, error) {
	var out []opencdc.Record
	select {
	case rec := <-r.ledger.out:
		out = append(out, rec)
	case err := <-r.fatalCh():
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for len(out) < n {
		select {
		case rec := <-r.ledger.out:
			out = append(out, rec)
		default:
			return out, nil
		}
	}
	return out, nil
}

func (r *Receiver) fatalCh() <-chan error { return r.fatal }

// Ack releases one record.
func (r *Receiver) Ack(pos opencdc.Position) error { return r.ledger.ack(pos) }

// Close answers every open request UNAVAILABLE (never success) and stops.
func (r *Receiver) Close(ctx context.Context) error {
	r.closeOnce.Do(func() { close(r.shutdown) })
	if r.srv == nil {
		return nil
	}
	done := make(chan struct{})
	go func() { r.srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		r.srv.Stop()
	case <-time.After(5 * time.Second):
		r.srv.Stop()
	}
	r.wg.Wait()
	return nil
}

// stop records a fatal error that Read returns: the source stops.
func (r *Receiver) stop(err error) {
	r.fatalOnce.Do(func() {
		r.fatalErr = err
		go func() {
			for {
				select {
				case r.fatal <- err:
				case <-r.shutdown:
					return
				}
			}
		}()
	})
}

// unavailable is the only refusal the receiver sends: the sender retries it.
func (r *Receiver) unavailable(code, format string, args ...any) error {
	st := status.New(codes.Unavailable, code+": "+fmt.Sprintf(format, args...))
	if d, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(r.opts.RetryDelay)}); err == nil {
		st = d
	}
	return st.Err() //nolint:wrapcheck // a gRPC status is the answer itself
}

// export handles one Export call. body is the decompressed request.
func (r *Receiver) export(ctx context.Context, body []byte) ([]byte, error) {
	markHandled(ctx)
	// guard: otlp-auth-checked tests=^TestExport_UnauthenticatedIsUnavailable$ pkgs=./internal/receiver
	if !r.authenticated(ctx) {
		r.log.Warn().Str("code", CodeAuthRejected).Msg("export request without a valid bearer token, answered UNAVAILABLE")
		return nil, r.unavailable(CodeAuthRejected, "authentication failed")
	}
	// Over maxRequestBytes: refuse retryably so the sender keeps it; an
	// operator can raise the limit within the sender's window (O14).
	// guard: otlp-request-too-large-retryable tests=^TestExport_TooLargeIsUnavailable$ pkgs=./internal/receiver
	if len(body) > r.opts.MaxRequestBytes {
		r.log.Error().Str("code", CodeRequestTooLarge).Int("size", len(body)).Int("limit", r.opts.MaxRequestBytes).
			Msg("export request over maxRequestBytes, answered UNAVAILABLE; the sender keeps it and retries: raise maxRequestBytes within its retry window")
		return nil, r.unavailable(CodeRequestTooLarge, "%d bytes over maxRequestBytes %d", len(body), r.opts.MaxRequestBytes)
	}
	received := r.now()
	req := plogotlp.NewExportRequest()
	var recs []opencdc.Record
	if raw, why, marked := unmarkRaw(body); marked {
		// A body the decompressor could not decompress (compression.go):
		// kept as received, like any malformed body.
		recs = []opencdc.Record{malformedRecord(raw, fmt.Errorf("%w: %s", errUndecompressable, why), "grpc", received)}
		r.log.Warn().Str("code", CodeMalformedBody).Int("size", len(raw)).Str("error", why).
			Msg("export body could not be decompressed, kept as one raw record")
	} else if err := req.UnmarshalProto(body); err != nil {
		// guard: otlp-malformed-kept tests=^TestExport_MalformedBodyIsKept$ pkgs=./internal/receiver
		recs = []opencdc.Record{malformedRecord(body, err, "grpc", received)}
		r.log.Warn().Str("code", CodeMalformedBody).Int("size", len(body)).Err(err).
			Msg("export body is not an OTLP request, kept as one raw record")
	} else {
		var merr error
		recs, merr = mapRequest(req, r.opts.PayloadFormat, "grpc", received)
		if merr != nil {
			return nil, r.unavailable(CodeConfigInvalid, "mapping the request: %v", merr)
		}
	}
	// A caller with no time left would retry whatever happens: refuse before
	// any record enters the pipeline, so that retry is not a duplicate.
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= deadlineMargin {
		return nil, r.unavailable(CodeAckTimeout, "the caller's deadline is too close to wait for acknowledgment")
	}
	pending, ok := r.ledger.add(recs)
	if !ok {
		return nil, r.unavailable(CodeBusy, "%d records pending, at the limit", r.opts.MaxPendingRecords)
	}
	return r.await(ctx, pending, len(recs))
}

// keepPanicked keeps the bytes of a request whose handling panicked as one
// raw record, waits for its ack, and answers like any request. If records
// were already enqueued before the panic, the raw record duplicates them;
// that is the price of never losing the request. A second panic, or a request
// that is not authenticated or is over the limit, is refused retryably.
func (r *Receiver) keepPanicked(ctx context.Context, body []byte, p any) (resp []byte, err error) {
	defer func() {
		if p2 := recover(); p2 != nil {
			r.log.Error().Str("code", CodeHandlerPanic).Interface("panic", p2).Msg("keeping a panicked request panicked too, answered UNAVAILABLE")
			resp, err = nil, r.unavailable(CodeHandlerPanic, "the receiver failed on this request")
		}
	}()
	r.log.Error().Str("code", CodeHandlerPanic).Interface("panic", p).Int("size", len(body)).
		Msg("export handler panicked; the request is kept as one raw record")
	if !r.authenticated(ctx) {
		return nil, r.unavailable(CodeAuthRejected, "authentication failed")
	}
	if len(body) > r.opts.MaxRequestBytes {
		return nil, r.unavailable(CodeRequestTooLarge, "%d bytes over maxRequestBytes %d", len(body), r.opts.MaxRequestBytes)
	}
	if raw, _, marked := unmarkRaw(body); marked {
		body = raw
	}
	rec := malformedRecord(body, fmt.Errorf("%w: %v", errHandlerPanic, p), "grpc", time.Now())
	rec.Metadata[MetaHandlerPanic] = metaTrue
	pending, ok := r.ledger.add([]opencdc.Record{rec})
	if !ok {
		return nil, r.unavailable(CodeBusy, "%d records pending, at the limit", r.opts.MaxPendingRecords)
	}
	return r.await(ctx, pending, 1)
}

// await answers success once every record of the request is acknowledged, and
// UNAVAILABLE at the ack timeout, before the caller's deadline, or on
// shutdown. The records stay in flight in the last three cases, so the
// sender's retry may duplicate them; it never loses them.
func (r *Receiver) await(ctx context.Context, pending *request, n int) ([]byte, error) {
	wait := r.ackTimeout
	if dl, ok := ctx.Deadline(); ok {
		// Answer before the caller gives up, whatever the profile declared (O5).
		// guard: otlp-deadline-clamp tests=^TestExport_AnswersBeforeTheCallersDeadline$ pkgs=./internal/receiver
		if left := time.Until(dl) - deadlineMargin; left < wait {
			r.log.Warn().Str("code", "otlp.deadline_shorter_than_ack_timeout").Dur("deadline_left", left).Dur("ack_timeout", r.ackTimeout).
				Msg("the caller's deadline is shorter than ackTimeout: sender.exportTimeout is declared too high")
			wait = max(left, 0)
		}
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-pending.done:
		// Invariant 1: success only after every record of the request was
		// acknowledged.
		resp, err := plogotlp.NewExportResponse().MarshalProto()
		if err != nil {
			return nil, r.unavailable(CodeConfigInvalid, "encoding the response: %v", err)
		}
		return resp, nil
	case <-t.C:
		r.log.Warn().Str("code", CodeAckTimeout).Int("records", n).Dur("waited", wait).
			Msg("records not acknowledged in time, answered UNAVAILABLE; the sender's retry may duplicate them")
		return nil, r.unavailable(CodeAckTimeout, "%d records not acknowledged within %s", n, wait)
	case <-r.shutdown:
		// Never success on shutdown (TestClose_AnswersUnavailable).
		return nil, r.unavailable(CodeAckTimeout, "receiver shutting down before the records were acknowledged")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *Receiver) authenticated(ctx context.Context) bool {
	if len(r.opts.BearerTokens) == 0 {
		return true // allowUnauthenticated on loopback, checked at Validate
	}
	md, _ := metadata.FromIncomingContext(ctx)
	for _, v := range md.Get("authorization") {
		tok, ok := strings.CutPrefix(v, "Bearer ")
		if !ok {
			continue
		}
		for _, want := range r.opts.BearerTokens {
			if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(tok)), []byte(strings.TrimSpace(want))) == 1 {
				return true
			}
		}
	}
	return false
}

// rawMsg carries the request bytes into the handler, so the receiver decides
// the size limit and keeps a malformed body.
type rawMsg struct{ b []byte }

var errCodecType = errors.New("rawCodec: unexpected message type")

var errUndecompressable = errors.New("the body could not be decompressed")

var errHandlerPanic = errors.New("the receiver panicked on this request")

// rawCodec is the server's codec: requests arrive as bytes, responses leave as
// bytes.
type rawCodec struct{}

func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	b, ok := v.(*rawMsg)
	if !ok {
		return nil, fmt.Errorf("%w: marshal %T", errCodecType, v)
	}
	return mem.BufferSlice{mem.SliceBuffer(b.b)}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	m, ok := v.(*rawMsg)
	if !ok {
		return fmt.Errorf("%w: unmarshal into %T", errCodecType, v)
	}
	m.b = data.Materialize()
	return nil
}

func (rawCodec) Name() string { return "proto" }

var serviceDesc = grpc.ServiceDesc{
	ServiceName: "opentelemetry.proto.collector.logs.v1.LogsService",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Export",
		Handler: func(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (out any, err error) {
			var in rawMsg
			if err := dec(&in); err != nil {
				return nil, err
			}
			recv, ok := srv.(*Receiver)
			if !ok {
				return nil, status.Error(codes.Unavailable, "otlp receiver not registered")
			}
			// A panic must not reach the library, which would answer
			// UNKNOWN or kill the plugin. A request that panics every time
			// would also loop on UNAVAILABLE until the sender drops it, so its
			// bytes are kept as one raw record instead (review B4 on #11),
			// like a malformed body.
			defer func() {
				if p := recover(); p != nil {
					var resp []byte
					// guard: otlp-panic-kept tests=^TestExport_PanicKeepsTheBytesOnce$ pkgs=./internal/receiver
					resp, err = recv.keepPanicked(ctx, in.b, p)
					out = &rawMsg{b: resp}
					if err != nil {
						out = nil
					}
				}
			}()
			resp, err := recv.export(ctx, in.b)
			if err != nil {
				return nil, err
			}
			return &rawMsg{b: resp}, nil
		},
	}},
	Metadata: "opentelemetry/proto/collector/logs/v1/logs_service.proto",
}

// hardCapStats sees an RPC the library ended before the handler ran. The
// library answers such an RPC itself, with a code the Collector treats as
// permanent (RESOURCE_EXHAUSTED over the hard cap, O15; UNIMPLEMENTED for an
// unknown compression; INTERNAL for a stream it could not read), so the
// sender drops the request. The source stops loudly (DeVaris, 2026-12-15,
// option (a), and review B1 on #11). A caller that cancelled or ran out of
// time is not a refusal: it retries.
type hardCapStats struct{ r *Receiver }

type handledKey struct{}

func markHandled(ctx context.Context) {
	if h, ok := ctx.Value(handledKey{}).(*handledFlag); ok {
		h.set()
	}
}

type handledFlag struct {
	mu sync.Mutex
	v  bool
}

func (h *handledFlag) set() { h.mu.Lock(); h.v = true; h.mu.Unlock() }
func (h *handledFlag) get() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.v
}

func (hardCapStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, handledKey{}, &handledFlag{})
}

func (s hardCapStats) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	end, ok := rs.(*stats.End)
	if !ok || end.Error == nil {
		return
	}
	st, _ := status.FromError(end.Error)
	h, _ := ctx.Value(handledKey{}).(*handledFlag)
	if h != nil && h.get() {
		return // the handler answered; it only sends UNAVAILABLE
	}
	switch st.Code() { //nolint:exhaustive // every other code is a refusal
	case codes.OK, codes.Canceled, codes.DeadlineExceeded:
		return
	case codes.ResourceExhausted:
		err := errf(CodeRequestOverHardCap, "maxRequestHardCap",
			"lower the sender's batch size under maxRequestBytes, restart the pipeline, and replay the lost request from its origin (runbook otlp-request-too-large)",
			"the gRPC library refused a request over maxRequestHardCap %d (%s); the sender drops it", s.r.opts.MaxRequestHardCap, st.Message())
		s.r.log.Error().Str("code", CodeRequestOverHardCap).Int("limit", s.r.opts.MaxRequestHardCap).Str("detail", st.Message()).
			Msg("request over the hard cap was dropped by the sender; stopping the source")
		// guard: otlp-hard-cap-stops tests=^TestExport_OverHardCapStopsTheSource$ pkgs=./internal/receiver
		s.r.stop(err)
	default:
		err := errf(CodeRequestRefusedByLibrary, "",
			"check the sender's compression (gzip, zstd, snappy or none) and transport, restart the pipeline, and replay the lost request from its origin",
			"the gRPC library refused a request before the receiver saw it with %s (%s); the sender drops it", st.Code(), st.Message())
		s.r.log.Error().Str("code", CodeRequestRefusedByLibrary).Str("grpc_code", st.Code().String()).Str("detail", st.Message()).
			Msg("request refused by the gRPC library was dropped by the sender; stopping the source")
		// guard: otlp-library-refusal-stops tests=^TestStats_LibraryRefusalStopsTheSource$ pkgs=./internal/receiver
		s.r.stop(err)
	}
}

func (hardCapStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (hardCapStats) HandleConn(context.Context, stats.ConnStats)                       {}
