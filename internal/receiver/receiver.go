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
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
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
	httpSrv    *http.Server
	httpLis    net.Listener
	httpSlots  chan struct{}
	now        func() time.Time

	shutdown  chan struct{}
	closeOnce sync.Once
	fatalOnce sync.Once
	fatal     chan error
	fatalErr  error
	stopped   atomic.Bool

	// keepHook, set in tests only, runs when keeping a panicked request.
	keepHook func()
	wg       sync.WaitGroup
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
		httpSlots: make(chan struct{}, opts.MaxConcurrentStreams),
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
	var tlsCfg *tls.Config
	if r.opts.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(r.opts.TLSCertFile, r.opts.TLSKeyFile)
		if err != nil {
			return errf(CodeConfigInvalid, "tls.certFile", "check the certificate and key files", "loading TLS key pair: %v", err)
		}
		tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		sopts = append(sopts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	if err := r.startHTTP(ctx, tlsCfg); err != nil {
		return err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", r.opts.Address)
	if err != nil {
		// The HTTP server is already serving. Source.Open does not keep a
		// Receiver that failed to start, so Teardown would never close it:
		// stop it here or its listener and goroutine outlive the failed Open.
		// guard: otlp-failed-start-releases-http tests=^TestStart_FailedGRPCListenReleasesHTTP$ pkgs=./internal/receiver
		r.abortHTTP()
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

// Addr is the gRPC address the receiver listens on (after Start).
func (r *Receiver) Addr() string { return r.lis.Addr().String() }

// HTTPAddr is the HTTP address, or "" when HTTP intake is off.
func (r *Receiver) HTTPAddr() string {
	if r.httpLis == nil {
		return ""
	}
	return r.httpLis.Addr().String()
}

func (r *Receiver) startHTTP(ctx context.Context, tlsCfg *tls.Config) error {
	if r.opts.HTTPAddress == "" {
		return nil
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", r.opts.HTTPAddress)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", r.opts.HTTPAddress, err)
	}
	if tlsCfg != nil {
		lis = tls.NewListener(lis, tlsCfg)
	}
	r.httpLis = lis
	r.httpSrv = &http.Server{
		Handler:           http.HandlerFunc(r.serveHTTP),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		_ = r.httpSrv.Serve(lis)
	}()
	r.log.Info().Str("address", lis.Addr().String()).Msg("otlp receiver listening on HTTP")
	return nil
}

// abortHTTP stops an HTTP server started by a Start that then failed.
func (r *Receiver) abortHTTP() {
	if r.httpSrv == nil {
		return
	}
	_ = r.httpSrv.Close()
	r.wg.Wait()
}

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
	hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	r.closeHTTP(hctx)
	if r.srv == nil {
		r.wg.Wait()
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
		r.stopped.Store(true)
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

// refusal is every non-success answer. gRPC sends it as UNAVAILABLE with
// RetryInfo, HTTP as 503 with Retry-After: the only answers a sender retries.
type refusal struct{ code, msg string }

func (f *refusal) Error() string { return f.code + ": " + f.msg }

func refuse(code, format string, args ...any) *refusal {
	return &refusal{code: code, msg: fmt.Sprintf(format, args...)}
}

// unavailable is the only refusal the gRPC side sends: the sender retries it.
func (r *Receiver) unavailable(f *refusal) error {
	st := status.New(codes.Unavailable, f.Error())
	if d, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(r.opts.RetryDelay)}); err == nil {
		st = d
	}
	return st.Err() //nolint:wrapcheck // a gRPC status is the answer itself
}

// export handles one gRPC Export call. body is the decompressed request.
func (r *Receiver) export(ctx context.Context, body []byte) ([]byte, error) {
	markHandled(ctx)
	md, _ := metadata.FromIncomingContext(ctx)
	if f := r.ingest(ctx, "grpc", md.Get("authorization"), body, decodeProto); f != nil {
		return nil, r.unavailable(f)
	}
	resp, err := plogotlp.NewExportResponse().MarshalProto()
	if err != nil {
		return nil, r.unavailable(refuse(CodeConfigInvalid, "encoding the response: %v", err))
	}
	return resp, nil
}

func decodeProto(b []byte) (plogotlp.ExportRequest, error) {
	req := plogotlp.NewExportRequest()
	return req, req.UnmarshalProto(b) //nolint:wrapcheck // reported as the malformed record's decode error
}

func decodeJSON(b []byte) (plogotlp.ExportRequest, error) {
	req := plogotlp.NewExportRequest()
	return req, req.UnmarshalJSON(b) //nolint:wrapcheck // reported as the malformed record's decode error
}

// ingest is the transport-independent core: authenticate, check the size,
// decode (or keep a malformed body), enqueue, and wait for every ack. It
// returns nil only when every record of the request was acknowledged.
func (r *Receiver) ingest(ctx context.Context, transport string, auth []string, body []byte,
	decode func([]byte) (plogotlp.ExportRequest, error),
) *refusal {
	// guard: otlp-auth-checked tests=^TestExport_UnauthenticatedIsUnavailable$|^TestHTTP_UnauthenticatedIs503$ pkgs=./internal/receiver
	if !r.authenticated(auth) {
		r.log.Warn().Str("code", CodeAuthRejected).Str("transport", transport).Msg("export request without a valid bearer token, refused retryably")
		return refuse(CodeAuthRejected, "authentication failed")
	}
	// Over maxRequestBytes: refuse retryably so the sender keeps it; an
	// operator can raise the limit within the sender's window (O14).
	// HTTP answers the same refusal earlier, while reading (TestHTTP_OversizedBodyIs503, TestHTTP_GzipBombIs503).
	// guard: otlp-request-too-large-retryable tests=^TestExport_TooLargeIsUnavailable$ pkgs=./internal/receiver
	if len(body) > r.opts.MaxRequestBytes {
		return r.tooLarge(transport, len(body))
	}
	received := r.now()
	var recs []opencdc.Record
	if raw, why, marked := unmarkRaw(body); marked {
		// A body the gRPC decompressor could not decompress (compression.go):
		// kept as received, like any malformed body.
		recs = []opencdc.Record{malformedRecord(raw, fmt.Errorf("%w: %s", errUndecompressable, why), transport, received)}
		r.malformed(transport, len(raw), errUndecompressable)
	} else if req, err := decode(body); err != nil {
		// guard: otlp-malformed-kept tests=^TestExport_MalformedBodyIsKept$|^TestHTTP_MalformedBodiesAreKept$ pkgs=./internal/receiver
		recs = []opencdc.Record{malformedRecord(body, err, transport, received)}
		r.malformed(transport, len(body), err)
	} else {
		var merr error
		recs, merr = mapRequest(req, r.opts.PayloadFormat, transport, received)
		if merr != nil {
			return refuse(CodeConfigInvalid, "mapping the request: %v", merr)
		}
	}
	return r.enqueueAndWait(ctx, recs)
}

func (r *Receiver) tooLarge(transport string, size int) *refusal {
	r.log.Error().Str("code", CodeRequestTooLarge).Str("transport", transport).Int("size", size).Int("limit", r.opts.MaxRequestBytes).
		Msg("export request over maxRequestBytes, refused retryably; the sender keeps it and retries: raise maxRequestBytes within its retry window")
	return refuse(CodeRequestTooLarge, "%d bytes over maxRequestBytes %d", size, r.opts.MaxRequestBytes)
}

func (r *Receiver) malformed(transport string, size int, err error) {
	r.log.Warn().Str("code", CodeMalformedBody).Str("transport", transport).Int("size", size).Err(err).
		Msg("export body is not an OTLP request, kept as one raw record")
}

func (r *Receiver) enqueueAndWait(ctx context.Context, recs []opencdc.Record) *refusal {
	// A caller with no time left would retry whatever happens: refuse before
	// any record enters the pipeline, so that retry is not a duplicate.
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= deadlineMargin {
		return refuse(CodeAckTimeout, "the caller's deadline is too close to wait for acknowledgment")
	}
	pending, ok := r.ledger.add(recs)
	if !ok {
		return refuse(CodeBusy, "%d records pending, at the limit", r.opts.MaxPendingRecords)
	}
	return r.await(ctx, pending, len(recs))
}

// keepPanicked keeps the bytes of a request whose handling panicked as one
// raw record, waits for its ack, and answers like any request (review B4 on
// #11). If records were already enqueued before the panic, the raw record
// duplicates them; that is the price of never losing the request. A second
// panic, or a request that is not authenticated or is over the limit, is
// refused retryably.
func (r *Receiver) keepPanicked(ctx context.Context, transport string, auth []string, body []byte, p any) (f *refusal) {
	defer func() {
		if p2 := recover(); p2 != nil {
			// The recovery itself failed, so the request cannot be kept and
			// would loop on a retryable refusal until the sender drops it.
			// Stop the source loudly instead; the sender keeps the request
			// while the source is down.
			r.log.Error().Str("code", CodeHandlerPanic).Interface("panic", p2).Interface("first_panic", p).
				Msg("keeping a panicked request panicked too; stopping the source")
			// guard: otlp-recovery-panic-stops tests=^TestExport_RecoveryPanicStopsTheSource$ pkgs=./internal/receiver
			r.stop(errf(CodeHandlerPanic, "", "report the request to the connector maintainers; the sender still holds it",
				"the receiver panicked on a request (%v) and again while keeping it (%v)", p, p2))
			f = refuse(CodeHandlerPanic, "the receiver failed on this request")
		}
	}()
	r.log.Error().Str("code", CodeHandlerPanic).Str("transport", transport).Interface("panic", p).Int("size", len(body)).
		Msg("export handler panicked; the request is kept as one raw record")
	if r.keepHook != nil {
		r.keepHook()
	}
	if !r.authenticated(auth) {
		return refuse(CodeAuthRejected, "authentication failed")
	}
	if len(body) > r.opts.MaxRequestBytes {
		return refuse(CodeRequestTooLarge, "%d bytes over maxRequestBytes %d", len(body), r.opts.MaxRequestBytes)
	}
	if raw, _, marked := unmarkRaw(body); marked {
		body = raw
	}
	rec := malformedRecord(body, fmt.Errorf("%w: %v", errHandlerPanic, p), transport, time.Now())
	rec.Metadata[MetaHandlerPanic] = metaTrue
	pending, ok := r.ledger.add([]opencdc.Record{rec})
	if !ok {
		return refuse(CodeBusy, "%d records pending, at the limit", r.opts.MaxPendingRecords)
	}
	return r.await(ctx, pending, 1)
}

// await returns nil once every record of the request is acknowledged, and a
// refusal at the ack timeout, before the caller's deadline, or on shutdown.
// The records stay in flight in the last three cases, so the sender's retry
// may duplicate them; it never loses them.
func (r *Receiver) await(ctx context.Context, pending *request, n int) *refusal {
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
		return nil
	case <-t.C:
		r.log.Warn().Str("code", CodeAckTimeout).Int("records", n).Dur("waited", wait).
			Msg("records not acknowledged in time, refused retryably; the sender's retry may duplicate them")
		return refuse(CodeAckTimeout, "%d records not acknowledged within %s", n, wait)
	case <-r.shutdown:
		// Never success on shutdown (TestClose_AnswersUnavailable).
		return refuse(CodeAckTimeout, "receiver shutting down before the records were acknowledged")
	case <-ctx.Done():
		return refuse(CodeAckTimeout, "the caller went away: %v", ctx.Err())
	}
}

// authenticated checks the request's authorization values (gRPC metadata or
// HTTP headers) against the configured bearer tokens.
func (r *Receiver) authenticated(auth []string) bool {
	if len(r.opts.BearerTokens) == 0 {
		return true // allowUnauthenticated on loopback, checked at Validate
	}
	for _, v := range auth {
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
					md, _ := metadata.FromIncomingContext(ctx)
					var f *refusal //nolint:staticcheck // the guard below must be a plain assignment
					// guard: otlp-panic-kept tests=^TestExport_PanicKeepsTheBytesOnce$|^TestHTTP_PanicKeepsTheBytesOnce$ pkgs=./internal/receiver
					f = recv.keepPanicked(ctx, "grpc", md.Get("authorization"), in.b, p)
					if f != nil {
						out, err = nil, recv.unavailable(f)
						return
					}
					resp, merr := plogotlp.NewExportResponse().MarshalProto()
					if merr != nil {
						out, err = nil, recv.unavailable(refuse(CodeConfigInvalid, "encoding the response: %v", merr))
						return
					}
					out, err = &rawMsg{b: resp}, nil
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
