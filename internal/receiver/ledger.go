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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/conduitio/conduit-commons/opencdc"
)

// request is one export request in flight: done closes when every record of
// it was acknowledged.
type request struct {
	remaining int
	done      chan struct{}
}

type entry struct {
	req   *request
	bytes int
}

// ledger holds the records of open requests until Source.Ack. Positions are
// synthetic, {v, epoch, seq}, with a random per-process epoch: they identify
// a record in this run only, because replay is the sender's job.
type ledger struct {
	mu           sync.Mutex
	epoch        string
	seq          uint64
	pending      map[uint64]entry
	pendingBytes int
	maxRecords   int
	maxBytes     int
	out          chan opencdc.Record
}

func newLedger(maxRecords, maxBytes int) *ledger {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &ledger{
		epoch: hex.EncodeToString(b[:]), pending: map[uint64]entry{},
		maxRecords: maxRecords, maxBytes: maxBytes,
		// Capacity equals the record limit, so add never blocks.
		out: make(chan opencdc.Record, maxRecords),
	}
}

type position struct {
	V     int    `json:"v"`
	Epoch string `json:"epoch"`
	Seq   uint64 `json:"seq"`
}

// add registers the records of one request and hands them to Read. It refuses
// the whole request when the pending limits would be passed: a request is
// either entirely in the pipeline or entirely refused.
func (l *ledger) add(recs []opencdc.Record) (*request, bool) {
	size := 0
	for _, r := range recs {
		size += len(r.Payload.After.Bytes())
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Capacity is checked before any record enters the pipeline.
	// guard: otlp-capacity-before-enqueue tests=^TestExport_BusyIsUnavailable$ pkgs=./internal/receiver
	if len(l.pending)+len(recs) > l.maxRecords || (len(l.pending) > 0 && l.pendingBytes+size > l.maxBytes) {
		return nil, false
	}
	req := &request{remaining: len(recs), done: make(chan struct{})}
	if len(recs) == 0 {
		close(req.done)
		return req, true
	}
	for i := range recs {
		l.seq++
		pos, err := json.Marshal(position{V: 1, Epoch: l.epoch, Seq: l.seq})
		if err != nil {
			panic(fmt.Sprintf("encoding a position: %v", err)) // a struct of an int, a string and a uint64
		}
		recs[i].Position = pos
		n := len(recs[i].Payload.After.Bytes())
		l.pending[l.seq] = entry{req: req, bytes: n}
		l.pendingBytes += n
		l.out <- recs[i]
	}
	return req, true
}

// ack releases one record and closes its request's done channel when it was
// the last one.
func (l *ledger) ack(pos opencdc.Position) error {
	var p position
	if err := json.Unmarshal(pos, &p); err != nil || p.V != 1 || p.Epoch != l.epoch {
		return errf(CodeUnknownPosition, "", "this is a bug in the pipeline or the connector: restart the pipeline and report it",
			"position %q was not emitted by this receiver", string(pos))
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.pending[p.Seq]
	if !ok {
		return errf(CodeUnknownPosition, "", "this is a bug in the pipeline or the connector: restart the pipeline and report it",
			"position %q is not pending (acknowledged twice?)", string(pos))
	}
	delete(l.pending, p.Seq)
	l.pendingBytes -= e.bytes
	e.req.remaining--
	// Invariant 1: the request is answered with success only when its last
	// record is acknowledged.
	// guard: otlp-answer-after-every-ack tests=^TestExport_AnswersOnlyAfterEveryAck$ pkgs=./internal/receiver
	if e.req.remaining == 0 {
		close(e.req.done)
	}
	return nil
}
