// Copyright 2026 Synadia Communications Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sink

import (
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Tuning shortens a Sink's timings for a test. A zero field keeps the
// default.
type Tuning struct {
	RetryBase      time.Duration
	AckTimeout     time.Duration
	AckFailWindow  time.Duration
	GoneAfter      time.Duration
	StatusInterval time.Duration
	AckReserve     time.Duration
	IdleWait       time.Duration
	// DrainDeadline puts the drain deadline this long after the drain
	// begins, in place of the Runtime's ShutdownContext.
	DrainDeadline time.Duration
}

// Tune applies t to s. Call it before the first Run.
func Tune(s *Sink, t Tuning) {
	set := func(dst *time.Duration, v time.Duration) {
		if v > 0 {
			*dst = v
		}
	}
	set(&s.tune.retryBase, t.RetryBase)
	set(&s.tune.ackTimeout, t.AckTimeout)
	set(&s.tune.ackFailWindow, t.AckFailWindow)
	set(&s.tune.goneAfter, t.GoneAfter)
	set(&s.tune.statusInterval, t.StatusInterval)
	set(&s.tune.ackReserve, t.AckReserve)
	set(&s.tune.idleWait, t.IdleWait)
	set(&s.tune.drainDeadline, t.DrainDeadline)
}

// WrapConsumer makes s read the durable through wrap, to inject failures.
// Call it before the first Run.
func WrapConsumer(s *Sink, wrap func(jetstream.Consumer) jetstream.Consumer) {
	s.wrap = wrap
}

// Close stops what a parked Sink keeps running, as the end of Run's ctx
// does. Call it only once Run has returned.
func Close(s *Sink) {
	s.unwatch()
	s.shutdown()
}

// ValidCode is validCode.
var ValidCode = validCode

// KeepaliveInterval is keepaliveInterval.
var KeepaliveInterval = keepaliveInterval
