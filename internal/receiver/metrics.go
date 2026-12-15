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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics of the receiver. The SDK has no connector metrics API, so they are
// registered on prometheus.DefaultRegisterer, as in the kafka and http
// connectors: a built-in copy appears on the engine's /metrics; a standalone
// process is not scraped, and the coded log lines are the signal there.
var (
	metricTooLarge = promauto.NewCounter(prometheus.CounterOpts{
		Name: "otlp_requests_too_large_total",
		Help: "Export requests over maxRequestBytes, answered UNAVAILABLE (the sender keeps and retries them).",
	})
	metricOverHardCap = promauto.NewCounter(prometheus.CounterOpts{
		Name: "otlp_requests_over_hard_cap_total",
		Help: "Export requests the gRPC library refused over maxRequestHardCap; the sender drops them and the source stops.",
	})
	metricMalformed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "otlp_malformed_bodies_total",
		Help: "Export bodies that were not OTLP requests, kept as raw records.",
	})
	metricAckTimeouts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "otlp_ack_timeouts_total",
		Help: "Export requests answered UNAVAILABLE because their records were not acknowledged in time.",
	})
	metricDeadlineShort = promauto.NewCounter(prometheus.CounterOpts{
		Name: "otlp_deadline_shorter_than_ack_timeout_total",
		Help: "gRPC requests whose own deadline was shorter than ackTimeout: sender.exportTimeout is declared too high.",
	})
)
