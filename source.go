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
	"context"
	"fmt"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-otlp/internal/receiver"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// CodeNotImplemented is returned by Open until the receiver lands.
const CodeNotImplemented = receiver.CodeNotImplemented

// Source is the OTLP logs receiver (security data connectors design, section
// 1d). This is the scaffold: it configures and refuses to open, so no pipeline
// can run a receiver that does not yet answer only after Source.Ack.
type Source struct {
	sdk.UnimplementedSource

	config SourceConfig
}

// SourceConfig is the receiver's configuration. Its settings arrive with the
// receiver.
type SourceConfig struct {
	sdk.DefaultSourceMiddleware
}

// NewSource returns the source wrapped in the default middleware.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source's configuration.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open refuses to start: the receiver is not implemented yet.
func (s *Source) Open(context.Context, opencdc.Position) error {
	if err := receiver.Ready(); err != nil {
		return fmt.Errorf("opening the otlp source: %w", err)
	}
	return nil
}

// Teardown has nothing to release.
func (s *Source) Teardown(context.Context) error {
	return nil
}
