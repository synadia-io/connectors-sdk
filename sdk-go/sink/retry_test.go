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
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestHold_KeepsStreamOrderThroughAnOutage guards D-18: a batch whose write
// fails is held and retried, never nak'd, and nothing new is pulled while
// it is held, so every message is written once, in stream order.
func TestHold_KeepsStreamOrderThroughAnOutage(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3", "4", "5", "6", "7", "8", "9")

	var outage atomic.Bool
	outage.Store(true)
	var mu sync.Mutex
	var written []uint64
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		if outage.Load() {
			return all(len(msgs), sink.Retry("unavailable"))
		}
		mu.Lock()
		written = append(written, seqsOf(msgs)...)
		mu.Unlock()
		return all(len(msgs), sink.Written())
	}}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 50 * time.Millisecond,
	}))

	for _, c := range rec.waitCalls(t, 4) {
		if !slices.Equal(c, []uint64{1, 2, 3}) {
			t.Fatalf("during the outage a call was handed %v, want only the held batch [1 2 3]", c)
		}
	}
	if info := e.info(); info.Delivered.Consumer != 3 {
		t.Errorf("deliveries during the outage = %d, want 3: nothing pulled while a batch is held",
			info.Delivered.Consumer)
	}
	outage.Store(false)

	info := e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 9 })
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(written, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}) {
		t.Errorf("written = %v, want 1..9, each once, in stream order", written)
	}
	if info.Delivered.Consumer != 9 {
		t.Errorf("deliveries = %d, want 9: nothing redelivered", info.Delivered.Consumer)
	}
	if got := counter(e.rt, "retried"); got < 9 {
		t.Errorf("retried = %d, want at least 9 (the held batch, handed again at least 3 times)", got)
	}
}

// TestHold_RetryBudgetParks guards the budget park: its reason names the
// last code and the first held message still failing, what was written is
// acked, and the rest stays held, with InProgress, until resume retries it.
func TestHold_RetryBudgetParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 500 * time.Millisecond})
	e.publish("1", "2", "3")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		for i, m := range msgs {
			if m.Seq == 2 {
				out[i] = sink.Retry("timeout")
			}
		}
		return out
	}}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 100 * time.Millisecond, RetryBudget: 400 * time.Millisecond,
	}))
	if got := r.parked(); got != "retry-budget-spent/timeout seq=2" {
		t.Fatalf("reason = %q, want retry-budget-spent/timeout seq=2", got)
	}
	if got := counter(e.rt, "parked"); got != 1 {
		t.Errorf("parked = %d, want 1", got)
	}

	// While parked, the held messages outlive several AckWaits unredelivered.
	time.Sleep(1600 * time.Millisecond)
	if info := e.info(); info.AckFloor.Stream != 1 || info.NumAckPending != 2 || info.Delivered.Consumer != 3 {
		t.Errorf("ack floor, ack pending, deliveries = %d, %d, %d, want 1, 2, 3",
			info.AckFloor.Stream, info.NumAckPending, info.Delivered.Consumer)
	}

	calls := rec.count()
	rec.setDecide(nil)
	r.resume()
	got := rec.waitCalls(t, calls+1)
	if !slices.Equal(got[calls], []uint64{2, 3}) {
		t.Errorf("after resume, call = %v, want the held [2 3]", got[calls])
	}
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 3 })
}

// TestHold_ProgressRestartsTheBudget guards that the budget bounds a batch
// making no progress: a throttled write that gets one message further on
// each attempt, ten attempts in all, finishes under a budget that the
// doubling backoff alone would spend in five.
func TestHold_ProgressRestartsTheBudget(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3", "4", "5", "6", "7", "8", "9", "10")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Retry("throttled"))
		out[0] = sink.Written()
		return out
	}}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 10, MaxAge: 200 * time.Millisecond, RetryBudget: 300 * time.Millisecond,
	}))
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 10 })
	r.running()
	for i, c := range rec.seqs()[:10] {
		if len(c) != 10-i || c[0] != uint64(i+1) {
			t.Errorf("call %d was handed %v, want %d..10", i, c, i+1)
		}
	}
	if got := counter(e.rt, "parked"); got != 0 {
		t.Errorf("parked = %d, want 0", got)
	}
}

// TestHold_OrderedRetriesLaterWrites guards D-18's default: a message after
// the first failure counts as not written, and is handed again with it.
func TestHold_OrderedRetriesLaterWrites(t *testing.T) {
	got := retryAfterMiddleFails(t, false)
	if !slices.Equal(got, []uint64{2, 3}) {
		t.Errorf("retry = %v, want [2 3]: message 3 came after the failure", got)
	}
}

// TestHold_UnorderedKeepsLaterWrites guards Config.Unordered: each message
// keeps its own outcome, so only the failure is handed again.
func TestHold_UnorderedKeepsLaterWrites(t *testing.T) {
	got := retryAfterMiddleFails(t, true)
	if !slices.Equal(got, []uint64{2}) {
		t.Errorf("retry = %v, want [2]", got)
	}
}

// retryAfterMiddleFails writes [1 2 3] with 2 failing once, and returns
// what the retry is handed.
func retryAfterMiddleFails(t *testing.T, unordered bool) []uint64 {
	t.Helper()
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3")

	rec := &recorder{decide: func(call int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		if call == 0 {
			out[1] = sink.Retry("timeout")
		}
		return out
	}}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 100 * time.Millisecond, Unordered: unordered,
	}))
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[0], []uint64{1, 2, 3}) {
		t.Fatalf("first call = %v, want [1 2 3]", got[0])
	}
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 3 })
	if w := counter(e.rt, "written"); w != 3 {
		t.Errorf("written = %d, want 3: each message counted once", w)
	}
	return got[1]
}

// TestPoison_ParksOnTheFirstPoison guards the poison park, ordered: at once,
// on the first poison message in stream order, with what was written before
// the first failure acked and the rest held.
func TestPoison_ParksOnTheFirstPoison(t *testing.T) {
	reason, info := poisonBatch(t, false)
	if reason != "bad-row seq=3" {
		t.Errorf("reason = %q, want bad-row seq=3", reason)
	}
	if info.AckFloor.Stream != 1 || info.NumAckPending != 3 {
		t.Errorf("ack floor, ack pending = %d, %d, want 1, 3: only the message before the first failure acked",
			info.AckFloor.Stream, info.NumAckPending)
	}
}

// TestPoison_UnorderedAcksLaterWrites guards the same park when unordered:
// a written message after the failures is acked too.
func TestPoison_UnorderedAcksLaterWrites(t *testing.T) {
	reason, info := poisonBatch(t, true)
	if reason != "bad-row seq=3" {
		t.Errorf("reason = %q, want bad-row seq=3", reason)
	}
	if info.NumAckPending != 2 {
		t.Errorf("ack pending = %d, want 2: messages 1 and 4 acked, 2 and 3 held", info.NumAckPending)
	}
}

// poisonBatch writes [1 2 3 4] as Written, Retry, Poison, and Poison
// (ordered) or Written (unordered), and returns the park and the durable's
// state once the acks have settled.
func poisonBatch(t *testing.T, unordered bool) (string, *jetstream.ConsumerInfo) {
	t.Helper()
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3", "4")

	last := sink.Poison("other")
	if unordered {
		last = sink.Written()
	}
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		return []sink.Outcome{sink.Written(), sink.Retry("timeout"), sink.Poison("bad-row"), last}[:len(msgs)]
	}}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 4, MaxAge: 200 * time.Millisecond, Unordered: unordered,
	}))
	reason := r.parked()
	if n := rec.count(); n != 1 {
		t.Errorf("handler calls = %d, want 1: poison parks at once, spending no budget", n)
	}
	want := 3
	if unordered {
		want = 2
	}
	return reason, e.waitInfo("the acks", func(i *jetstream.ConsumerInfo) bool { return i.NumAckPending == want })
}

// TestReason_CarriesCodesOnly guards D-19: whatever the Handler returns, a
// reason is built from valid codes, never from data or error text.
func TestReason_CarriesCodesOnly(t *testing.T) {
	for _, tt := range []struct {
		name   string
		handle sink.Handler
		want   string
	}{
		{"invalid poison code", func(_ context.Context, msgs []sink.Message) []sink.Outcome {
			return all(len(msgs), sink.Poison("rejected: user@example.com said no"))
		}, "write-rejected seq=1"},
		{"invalid retry code", func(_ context.Context, msgs []sink.Message) []sink.Outcome {
			return all(len(msgs), sink.Retry("Timeout"))
		}, "retry-budget-spent/write-failed seq=1"},
		{"compound code", func(_ context.Context, msgs []sink.Message) []sink.Outcome {
			return all(len(msgs), sink.Retry("http-503/throttled"))
		}, "retry-budget-spent/http-503/throttled seq=1"},
		{"missing outcome", func(context.Context, []sink.Message) []sink.Outcome {
			return nil
		}, "no-outcome seq=1"},
		{"zero outcome", func(_ context.Context, msgs []sink.Message) []sink.Outcome {
			return make([]sink.Outcome, len(msgs))
		}, "no-outcome seq=1"},
		{"panic", func(context.Context, []sink.Message) []sink.Outcome {
			panic("secret payload")
		}, "handler-panic seq=1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			e.stream()
			e.publish("secret payload")
			r := e.run(newSink(t, sink.Config{
				Handler: tt.handle, Consumer: spec(jetstream.ConsumerConfig{}),
				MaxCount: 1, RetryBudget: 100 * time.Millisecond,
			}))
			if got := r.parked(); got != tt.want {
				t.Errorf("reason = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestValidCode guards D-19's code grammar.
func TestValidCode(t *testing.T) {
	for code, want := range map[string]bool{
		"write-rejected":             true,
		"retry-budget-spent/timeout": true,
		"http-503":                   true,
		"":                           false,
		"a//b":                       false,
		"/a":                         false,
		"a/":                         false,
		"Timeout":                    false,
		"time out":                   false,
		"seq=1":                      false,
		"naïve":                      false,
		"a_b":                        false,
	} {
		if got := sink.ValidCode(code); got != want {
			t.Errorf("ValidCode(%q) = %v, want %v", code, got, want)
		}
	}
}
