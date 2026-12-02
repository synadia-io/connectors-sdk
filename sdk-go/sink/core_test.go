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

package sink_test

import (
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// publishCore publishes each payload to subj over core NATS, once the
// Sink's subscription is in place.
func (e *env) publishCore(subj string, payloads ...string) {
	e.t.Helper()
	waitFor(e.t, "the subscription", func() bool { return e.nc.NumSubscriptions() > 0 })
	if err := e.nc.Flush(); err != nil {
		e.t.Fatal(err)
	}
	for _, p := range payloads {
		if err := e.obs.Publish(subj, []byte(p)); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := e.obs.Flush(); err != nil {
		e.t.Fatal(err)
	}
}

// TestCore_HoldRetryParkAndSkip guards a sink on core NATS: messages are
// numbered by the Sink's receive counter from 1, a failed batch is held and
// retried in order, poison parks on that number, and skip drops the
// message. The cursor stays null: there is no durable to count.
func TestCore_HoldRetryParkAndSkip(t *testing.T) {
	e := newEnv(t)
	rec := &recorder{decide: func(call int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		for i, m := range msgs {
			switch {
			case call == 0:
				out[i] = sink.Retry("busy")
			case m.Seq == 5:
				out[i] = sink.Poison("bad-row")
			}
		}
		return out
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Subject: "c.>", MaxCount: 3, MaxAge: 300 * time.Millisecond}))

	e.publishCore("c.a", "1", "2", "3")
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[0], []uint64{1, 2, 3}) || !slices.Equal(got[1], []uint64{1, 2, 3}) {
		t.Fatalf("calls = %v, want [1 2 3] and its retry", got)
	}
	if m := rec.call(0)[2]; m.Subject != "c.a" || string(m.Data) != "3" {
		t.Errorf("third message = %+v, want subject c.a and data 3", m)
	}

	e.publishCore("c.b", "4", "5")
	if got := r.parked(); got != "bad-row seq=5" {
		t.Fatalf("reason = %q, want bad-row seq=5", got)
	}
	if err := r.s.Skip(r.ctx, r.rt, "4"); err == nil {
		t.Error("Skip(4): error = nil, want one: the key is the reason's seq=5")
	}
	r.skip("5")
	e.publishCore("c.c", "6")
	got = rec.waitCalls(t, 4)
	if !slices.Equal(got[3], []uint64{6}) {
		t.Errorf("after skip, batch = %v, want [6]: 5 dropped", got[3])
	}
	if w, s := counter(e.rt, "written"), counter(e.rt, "skipped"); w != 5 || s != 1 {
		t.Errorf("written, skipped = %d, %d, want 5, 1", w, s)
	}
	if c := e.rt.Status.Snapshot().Cursor; c != nil {
		t.Errorf("cursor = %+v, want null on core NATS", c)
	}
}

// TestCore_SkipSurvivesAParkInSetup guards that a skip Skip accepted is
// not lost when Run, entered again, parks before applying it: here because
// subscribing fails on a closed connection. The resume after that still
// drops the skipped message.
func TestCore_SkipSurvivesAParkInSetup(t *testing.T) {
	e := newEnv(t)
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		for i, m := range msgs {
			if m.Seq == 2 {
				out[i] = sink.Poison("bad-row")
			}
		}
		return out
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Subject: "c.>", MaxCount: 3, MaxAge: 300 * time.Millisecond}))
	e.publishCore("c.a", "1", "2", "3")
	if got := r.parked(); got != "bad-row seq=2" {
		t.Fatalf("reason = %q, want bad-row seq=2", got)
	}

	if err := r.s.Skip(r.ctx, r.rt, "2"); err != nil {
		t.Fatalf("Skip: %v", err)
	}
	e.nc.Close()
	r.start()
	if got := r.parked(); got != "subscribe-failed" {
		t.Fatalf("on a closed connection, reason = %q, want subscribe-failed", got)
	}

	nc, err := nats.Connect(e.obs.ConnectedUrl())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	r.rt.Conn = nc
	r.resume()
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[1], []uint64{3}) {
		t.Errorf("after resume, batch = %v, want [3]: the skip of 2 applied", got[1])
	}
	if s := counter(e.rt, "skipped"); s != 1 {
		t.Errorf("skipped = %d, want 1", s)
	}
}

// TestCore_RetryBudgetParks guards the budget park on core NATS.
func TestCore_RetryBudgetParks(t *testing.T) {
	e := newEnv(t)
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		return all(len(msgs), sink.Retry("busy"))
	}}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Subject: "c.x", Queue: "q", MaxCount: 1, RetryBudget: 200 * time.Millisecond,
	}))
	e.publishCore("c.x", "1")
	if got := r.parked(); got != "retry-budget-spent/busy seq=1" {
		t.Errorf("reason = %q, want retry-budget-spent/busy seq=1", got)
	}
	if n := rec.count(); n < 3 {
		t.Errorf("handler calls = %d, want the batch retried before the park", n)
	}
}
