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
// Package receiver will hold the OTLP logs receiver: gRPC and HTTP intake, the
// ledger that answers an export only after Source.Ack for every record of it,
// sender profiles and the LogRecord mapping (security data connectors design,
// section 1d, and its OTLP premises addendum).
//
// # Invariants
//
//   - Until the receiver exists, nothing opens: Ready fails with
//     CodeNotImplemented, so no pipeline can run a source that would answer
//     senders without having handled their data.
package receiver

import (
	"errors"
	"fmt"
)

// CodeNotImplemented is returned until the receiver lands. Codes are API:
// never renamed or reused.
const CodeNotImplemented = "otlp.not_implemented"

// ErrNotImplemented is the scaffold's refusal.
var ErrNotImplemented = errors.New("the otlp receiver is not implemented yet; this build is a scaffold")

// implemented turns true with the receiver.
const implemented = false

// Ready reports whether the receiver can open.
func Ready() error {
	// A scaffold that opened would read nothing and answer no sender: refuse
	// instead. The receiver PR removes this guard.
	// guard: scaffold-refuses-open tests=^TestReady_ScaffoldRefuses$ pkgs=./internal/receiver
	if !implemented {
		return fmt.Errorf("%s: %w", CodeNotImplemented, ErrNotImplemented)
	}
	return nil
}
