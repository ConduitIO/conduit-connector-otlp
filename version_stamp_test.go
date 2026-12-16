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

package otlp

import (
	"os"
	"testing"
)

// TestSpecification_VersionStamp is run by scripts/check-version-stamp.sh
// with EXPECT_VERSION set and the release's -ldflags (from .goreleaser.yml):
// it fails if the -X flag does not reach the version the specification
// reports. Conduit keys a standalone plugin by that version, so an unstamped
// "(devel)" binary breaks every pipeline that pins a version, and the linker
// ignores -X for a symbol that does not exist. Without EXPECT_VERSION it
// checks the development default.
func TestSpecification_VersionStamp(t *testing.T) {
	want := os.Getenv("EXPECT_VERSION")
	if want == "" {
		want = "(devel)"
	}
	if got := Connector.NewSpecification().Version; got != want {
		t.Fatalf("specification version %q, want %q: check the -X path in the release ldflags", got, want)
	}
}
