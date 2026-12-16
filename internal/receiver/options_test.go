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
	"errors"
	"testing"
	"time"
)

func validOptions() Options {
	return Options{
		Address: "127.0.0.1:0", HTTPAddress: "127.0.0.1:0", AllowUnauthenticated: true,
		SenderProfile: ProfileCollectorPersistentQueue, SenderExportTimeout: 5 * time.Second,
		SenderRetryWindow: RetryWindowUnlimited, MinSenderRetryWindow: time.Hour,
		MaxRequestBytes: 64 << 20, MaxRequestHardCap: 256 << 20, MaxConcurrentStreams: 4,
		MaxPendingRecords: 1000, MaxPendingBytes: 64 << 20, PayloadFormat: FormatOTLPJSON,
	}
}

func TestOptions_Refusals(t *testing.T) {
	cases := map[string]struct {
		mut  func(*Options)
		code string
	}{
		"no sender profile":           {func(o *Options) { o.SenderProfile = "" }, CodeSenderRequired},
		"sdk sender":                  {func(o *Options) { o.SenderProfile = ProfileSDK }, CodeSenderCannotReplay},
		"collector with memory queue": {func(o *Options) { o.SenderProfile = ProfileCollectorMemoryQueue }, CodeSenderCannotReplay},
		"unknown profile":             {func(o *Options) { o.SenderProfile = "fluentbit" }, CodeConfigInvalid},
		"collector default window 5m": {func(o *Options) { o.SenderRetryWindow = "5m" }, CodeSenderCannotReplay},
		"window under a raised floor": {func(o *Options) { o.SenderRetryWindow = "2h"; o.MinSenderRetryWindow = 6 * time.Hour }, CodeSenderCannotReplay},
		"window 0 means no retries":   {func(o *Options) { o.SenderRetryWindow = "0" }, CodeSenderCannotReplay},
		"window missing":              {func(o *Options) { o.SenderRetryWindow = "" }, CodeConfigInvalid},
		"window not a duration":       {func(o *Options) { o.SenderRetryWindow = "forever" }, CodeConfigInvalid},
		"floor below 15m":             {func(o *Options) { o.MinSenderRetryWindow = 10 * time.Minute; o.SenderRetryWindow = "12m" }, CodeConfigInvalid},
		"ack timeout at the deadline": {func(o *Options) { o.AckTimeout = 5 * time.Second }, CodeAckTimeoutExceedsDeadline},
		"ack timeout in the margin":   {func(o *Options) { o.AckTimeout = 4900 * time.Millisecond }, CodeAckTimeoutExceedsDeadline},
		"no auth off loopback":        {func(o *Options) { o.Address = "0.0.0.0:4317" }, CodeAuthRequired},
		"no auth, HTTP off loopback":  {func(o *Options) { o.HTTPAddress = "0.0.0.0:4318" }, CodeAuthRequired},
		"no auth at all":              {func(o *Options) { o.AllowUnauthenticated = false }, CodeAuthRequired},
		"empty bearer token":          {func(o *Options) { o.BearerTokens = []string{" "} }, CodeConfigInvalid},
		"hard cap below the limit":    {func(o *Options) { o.MaxRequestHardCap = 1 << 20 }, CodeConfigInvalid},
		"zero streams":                {func(o *Options) { o.MaxConcurrentStreams = 0 }, CodeConfigInvalid},
		"unknown payload format":      {func(o *Options) { o.PayloadFormat = "json" }, CodeConfigInvalid},
		"one TLS file":                {func(o *Options) { o.TLSCertFile = "c.pem" }, CodeConfigInvalid},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			o := validOptions()
			tc.mut(&o)
			_, err := o.Validate()
			var e *Error
			if !errors.As(err, &e) || e.Code != tc.code {
				t.Fatalf("want %s, got %v", tc.code, err)
			}
		})
	}
}

func TestOptions_Admitted(t *testing.T) {
	cases := map[string]func(*Options){
		"unlimited window":          func(*Options) {},
		"window at the floor":       func(o *Options) { o.SenderRetryWindow = "1h" },
		"sdk with the named opt-in": func(o *Options) { o.SenderProfile = ProfileSDK; o.AllowVolatileQueue = true; o.SenderRetryWindow = "" },
		"bearer token off loopback": func(o *Options) {
			o.Address = "0.0.0.0:4317"
			o.AllowUnauthenticated = false
			o.BearerTokens = []string{"t"}
		},
		"localhost unauthenticated": func(o *Options) { o.Address = "localhost:4317" },
	}
	for name, mut := range cases {
		t.Run(name, func(t *testing.T) {
			o := validOptions()
			mut(&o)
			ack, err := o.Validate()
			if err != nil {
				t.Fatal(err)
			}
			if ack != o.SenderExportTimeout/2 {
				t.Fatalf("default ack timeout %s, want half the export timeout", ack)
			}
		})
	}
}
