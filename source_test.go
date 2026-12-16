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

package otlp_test

import (
	"context"
	"strings"
	"testing"

	otlp "github.com/conduitio/conduit-connector-otlp"
)

func TestSource_TeardownWithoutOpen(t *testing.T) {
	if err := otlp.NewSource().Teardown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// The scaffold must never run: a receiver that does not answer after
// Source.Ack would tell senders their data was delivered.
func TestSource_ScaffoldRefusesToOpen(t *testing.T) {
	err := (&otlp.Source{}).Open(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), otlp.CodeNotImplemented) {
		t.Fatalf("want %s, got %v", otlp.CodeNotImplemented, err)
	}
}
