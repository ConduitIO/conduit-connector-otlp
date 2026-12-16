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
	"fmt"
	"net"
	"strings"
	"time"
)

// Stable error codes. Codes are API: never renamed or reused.
const (
	// CodeConfigInvalid marks a setting the receiver refuses.
	CodeConfigInvalid = "otlp.config_invalid"
	// CodeSenderRequired: sender.profile is not set.
	CodeSenderRequired = "otlp.sender_required"
	// CodeSenderCannotReplay: the declared sender loses data it cannot
	// deliver (in-memory queue, SDK, or a retry window under the floor).
	CodeSenderCannotReplay = "otlp.sender_cannot_replay"
	// CodeAckTimeoutExceedsDeadline: ackTimeout is not below the sender's
	// export timeout, so a success could arrive after the sender gave up.
	CodeAckTimeoutExceedsDeadline = "otlp.ack_timeout_exceeds_deadline"
	// CodeAuthRequired: no authentication on a non-loopback address.
	CodeAuthRequired = "otlp.auth_required"
	// CodeAuthRejected: a request did not authenticate (answered UNAVAILABLE).
	CodeAuthRejected = "otlp.auth_rejected"
	// CodeRequestTooLarge: a request over maxRequestBytes (answered
	// UNAVAILABLE; the sender keeps and retries it).
	CodeRequestTooLarge = "otlp.request_too_large"
	// CodeRequestOverHardCap: the gRPC library refused a request over
	// maxRequestHardCap before the receiver saw it; the sender drops it. The
	// source stops.
	CodeRequestOverHardCap = "otlp.request_over_hard_cap"
	// CodeRequestRefusedByLibrary: the gRPC library refused a request before
	// the receiver saw it with a code the sender treats as permanent (an
	// unknown compression, an unreadable stream); the sender drops it. The
	// source stops.
	CodeRequestRefusedByLibrary = "otlp.request_refused_by_library"
	// CodeBodyReadFailed: reading an HTTP request body failed (the client
	// went away or stalled); nothing was taken, answered 503.
	CodeBodyReadFailed = "otlp.body_read_failed"
	// CodeHandlerPanic: the handler panicked; the request is kept as one raw
	// record (metadata otlp.handler_panic).
	CodeHandlerPanic = "otlp.handler_panic"
	// CodeMalformedBody: a request body that is not an OTLP export request,
	// kept as one raw record.
	CodeMalformedBody = "otlp.malformed_body"
	// CodeBusy: the pending limits are reached (answered UNAVAILABLE).
	CodeBusy = "otlp.busy"
	// CodeAckTimeout: the records of a request were not acknowledged in time
	// (answered UNAVAILABLE; the sender's retry is a duplicate).
	CodeAckTimeout = "otlp.ack_timeout"
	// CodeUnknownPosition: an Ack for a position this receiver did not emit.
	CodeUnknownPosition = "otlp.unknown_position"
)

// Error is a coded, machine-actionable error.
type Error struct {
	Code, Path, Msg, Fix string
}

func (e *Error) Error() string {
	s := e.Code
	if e.Path != "" {
		s += " (" + e.Path + ")"
	}
	s += ": " + e.Msg
	if e.Fix != "" {
		s += ". Fix: " + e.Fix
	}
	return s
}

func errf(code, path, fix, format string, args ...any) *Error {
	return &Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}

// Sender profiles.
const (
	ProfileCollectorPersistentQueue = "collector-persistent-queue"
	ProfileCollectorMemoryQueue     = "collector-memory-queue"
	ProfileSDK                      = "sdk"
)

// RetryWindowUnlimited declares a sender that retries forever (the
// Collector's `max_elapsed_time: 0`). It is spelled out because `0` means
// "no retries" in the webhook source and is refused here too.
const RetryWindowUnlimited = "unlimited"

// MinRetryWindowFloor is the lowest minSenderRetryWindow accepted: below it a
// routine Conduit restart outlasts the sender's retries.
const MinRetryWindowFloor = 15 * time.Minute

// Payload formats.
const (
	FormatOTLPJSON  = "otlp-json"
	FormatOTLPProto = "otlp-proto"
)

// Options configures a Receiver.
type Options struct {
	Address string
	// HTTPAddress is the OTLP/HTTP listen address; "" turns HTTP intake off.
	HTTPAddress string

	BearerTokens         []string
	AllowUnauthenticated bool
	TLSCertFile          string
	TLSKeyFile           string

	SenderProfile        string
	SenderExportTimeout  time.Duration
	SenderRetryWindow    string
	MinSenderRetryWindow time.Duration
	AllowVolatileQueue   bool
	AckTimeout           time.Duration

	MaxRequestBytes      int
	MaxRequestHardCap    int
	MaxConcurrentStreams uint32
	MaxPendingRecords    int
	MaxPendingBytes      int

	PayloadFormat string

	// RetryDelay is the delay suggested with UNAVAILABLE (RetryInfo). The
	// sender caps it at its own max_interval.
	RetryDelay time.Duration
}

// deadlineMargin is how long before the caller's deadline the receiver
// answers, so the answer arrives before the sender gives up.
const deadlineMargin = 250 * time.Millisecond

// Validate checks the options and returns the effective ack timeout.
func (o *Options) Validate() (time.Duration, error) {
	if err := o.checkSender(); err != nil {
		return 0, err
	}
	if err := o.checkAuth(); err != nil {
		return 0, err
	}
	if err := o.checkLimits(); err != nil {
		return 0, err
	}
	switch o.PayloadFormat {
	case FormatOTLPJSON, FormatOTLPProto:
	default:
		return 0, errf(CodeConfigInvalid, "payload.format", "use otlp-json or otlp-proto", "unknown payload.format %q", o.PayloadFormat)
	}
	if (o.TLSCertFile == "") != (o.TLSKeyFile == "") {
		return 0, errf(CodeConfigInvalid, "tls.certFile", "set both tls.certFile and tls.keyFile, or neither", "only one of the TLS files is set")
	}
	return o.ackTimeout()
}

func (o *Options) checkSender() error {
	// guard: otlp-sender-required tests=^TestOptions_Refusals$ pkgs=./internal/receiver
	if o.SenderProfile == "" {
		return errf(CodeSenderRequired, "sender.profile",
			"declare the sender: collector-persistent-queue (a Collector with sending_queue.storage), collector-memory-queue or sdk",
			"sender.profile is required: the receiver's guarantee ends at the sender's queue and retry window")
	}
	switch o.SenderProfile {
	case ProfileCollectorPersistentQueue:
	case ProfileCollectorMemoryQueue, ProfileSDK:
		// guard: otlp-volatile-sender-refused tests=^TestOptions_Refusals$ pkgs=./internal/receiver
		if !o.AllowVolatileQueue {
			return errf(CodeSenderCannotReplay, "sender.profile",
				"use a Collector with sending_queue.storage (file_storage), or set sender.allowVolatileQueue to accept losing what the sender holds in memory",
				"a %s sender keeps undelivered data in memory and loses it on restart or after its export timeout", o.SenderProfile)
		}
	default:
		return errf(CodeConfigInvalid, "sender.profile", "use collector-persistent-queue, collector-memory-queue or sdk",
			"unknown sender.profile %q", o.SenderProfile)
	}
	if o.SenderExportTimeout <= 0 {
		return errf(CodeConfigInvalid, "sender.exportTimeout", "set the sender's exporter timeout (the Collector's default is 5s)",
			"sender.exportTimeout must be positive")
	}
	if o.MinSenderRetryWindow < MinRetryWindowFloor {
		return errf(CodeConfigInvalid, "minSenderRetryWindow", "use 15m or more",
			"minSenderRetryWindow %s is below the %s floor", o.MinSenderRetryWindow, MinRetryWindowFloor)
	}
	if o.SenderProfile != ProfileCollectorPersistentQueue {
		return nil // admitted by name, with its loss accepted
	}
	if strings.TrimSpace(o.SenderRetryWindow) == "" {
		return errf(CodeConfigInvalid, "sender.retryWindow",
			"set it to the Collector's retry_on_failure.max_elapsed_time, or `unlimited` for max_elapsed_time: 0",
			"sender.retryWindow is required for collector-persistent-queue")
	}
	if o.SenderRetryWindow == RetryWindowUnlimited {
		return nil
	}
	w, err := time.ParseDuration(o.SenderRetryWindow)
	if err != nil {
		return errf(CodeConfigInvalid, "sender.retryWindow", "use a duration such as 6h, or `unlimited`",
			"sender.retryWindow %q is not a duration", o.SenderRetryWindow)
	}
	// The Collector deletes a queued item when max_elapsed_time runs out,
	// persistent queue or not (premise O7), so the window bounds an outage.
	// `0` is refused: in the webhook source it means no retries.
	// guard: otlp-retry-window-floor tests=^TestOptions_Refusals$ pkgs=./internal/receiver
	if w < o.MinSenderRetryWindow {
		return errf(CodeSenderCannotReplay, "sender.retryWindow",
			"raise the Collector's retry_on_failure.max_elapsed_time (0 means retry forever: declare `unlimited`), or lower minSenderRetryWindow",
			"the sender drops data after %s of failed retries, under minSenderRetryWindow %s (the Collector's default is 5m)", w, o.MinSenderRetryWindow)
	}
	return nil
}

func (o *Options) checkAuth() error {
	if len(o.BearerTokens) > 0 {
		for _, t := range o.BearerTokens {
			if strings.TrimSpace(t) == "" {
				return errf(CodeConfigInvalid, "auth.bearer.tokens", "remove the empty entry", "a bearer token is empty")
			}
		}
		return nil
	}
	if !o.AllowUnauthenticated {
		return errf(CodeAuthRequired, "auth.bearer.tokens", "set auth.bearer.tokens, or allowUnauthenticated on a loopback address",
			"the receiver needs authentication")
	}
	for path, addr := range map[string]string{"address": o.Address, "http.address": o.HTTPAddress} {
		if addr == "" {
			continue
		}
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return errf(CodeConfigInvalid, path, "use host:port", "%s %q: %v", path, addr, err)
		}
		ip := net.ParseIP(host)
		// guard: otlp-unauthenticated-loopback tests=^TestOptions_Refusals$ pkgs=./internal/receiver
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return errf(CodeAuthRequired, "allowUnauthenticated", "set auth.bearer.tokens, or listen on 127.0.0.1",
				"allowUnauthenticated is allowed only on a loopback address, not %q (%s)", host, path)
		}
	}
	return nil
}

func (o *Options) checkLimits() error {
	switch {
	case o.MaxRequestBytes <= 0:
		return errf(CodeConfigInvalid, "maxRequestBytes", "use a positive size", "maxRequestBytes must be positive")
	case o.MaxRequestHardCap < o.MaxRequestBytes:
		return errf(CodeConfigInvalid, "maxRequestHardCap", "set maxRequestHardCap at or above maxRequestBytes",
			"maxRequestHardCap %d is below maxRequestBytes %d: requests between them would be dropped by the sender", o.MaxRequestHardCap, o.MaxRequestBytes)
	case o.MaxConcurrentStreams == 0:
		return errf(CodeConfigInvalid, "maxConcurrentStreams", "use 1 or more", "maxConcurrentStreams must be positive")
	case o.MaxPendingRecords <= 0 || o.MaxPendingBytes <= 0:
		return errf(CodeConfigInvalid, "maxPendingRecords", "use positive limits", "maxPendingRecords and maxPendingBytes must be positive")
	}
	return nil
}

// ackTimeout returns the effective ack timeout: AckTimeout, or half the
// export timeout, and always below the export timeout by deadlineMargin.
func (o *Options) ackTimeout() (time.Duration, error) {
	t := o.AckTimeout
	if t == 0 {
		t = o.SenderExportTimeout / 2
	}
	// guard: otlp-ack-timeout-below-deadline tests=^TestOptions_Refusals$ pkgs=./internal/receiver
	if t <= 0 || t > o.SenderExportTimeout-deadlineMargin {
		return 0, errf(CodeAckTimeoutExceedsDeadline, "ackTimeout",
			fmt.Sprintf("use an ackTimeout below %s (sender.exportTimeout minus %s)", o.SenderExportTimeout-deadlineMargin, deadlineMargin),
			"ackTimeout %s would answer after the sender's export timeout %s, and the sender would retry records already delivered", t, o.SenderExportTimeout)
	}
	return t, nil
}
