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
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestDrain_AcksWrittenAndLeavesTheRest guards the drain: the write in
// flight when Run's ctx ends finishes, under a ctx that is not cancelled
// with Run's, what it wrote is acked, and the rest is left unacked, not
// nak'd, and not retried.
func TestDrain_AcksWrittenAndLeavesTheRest(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3")

	started, release := make(chan struct{}), make(chan struct{})
	ctxErr := make(chan error, 1)
	rec := &recorder{}
	handler := func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
		rec.handle(ctx, msgs)
		close(started)
		<-release
		ctxErr <- ctx.Err()
		return []sink.Outcome{sink.Written(), sink.Written(), sink.Retry("timeout")}
	}
	r := e.run(newSink(t, sink.Config{
		Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 200 * time.Millisecond,
	}))
	<-started
	r.cancel()
	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := r.result(); err != nil {
		t.Errorf("Run = %v, want nil after a drain", err)
	}
	waitSinkGoroutinesGone(t)
	if err := <-ctxErr; err != nil {
		t.Errorf("the handler's ctx = %v when the drain began, want it live until the drain deadline", err)
	}
	info := e.info()
	if info.AckFloor.Stream != 2 || info.NumAckPending != 1 {
		t.Errorf("ack floor, ack pending = %d, %d, want 2, 1", info.AckFloor.Stream, info.NumAckPending)
	}
	if n := rec.count(); n != 1 {
		t.Errorf("handler calls = %d, want 1: no retry once draining", n)
	}

	// Not nak'd: message 3 is still pending its ack deadline, so a pull
	// gets nothing.
	c, err := e.js.Consumer(context.Background(), testStream, testDurable)
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := c.FetchNoWait(10)
	if err != nil {
		t.Fatal(err)
	}
	for m := range msgs.Messages() {
		md, _ := m.Metadata()
		t.Errorf("a pull got stream seq %d: the drain nak'd it", md.Sequence.Stream)
	}
}

// TestDrain_AcksAWriteCutAtItsDeadline guards the drain's two deadlines:
// the Handler's ctx ends AckReserve before the drain deadline, so a write
// that runs until its ctx ends is still acked, in the time kept for the
// acks.
func TestDrain_AcksAWriteCutAtItsDeadline(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	started := make(chan struct{})
	cut := make(chan time.Duration, 1)
	var drainAt time.Time
	handler := func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
		close(started)
		<-ctx.Done()
		cut <- time.Since(drainAt)
		return all(len(msgs), sink.Written())
	}
	r := e.run(newSink(t, sink.Config{Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{DrainDeadline: 800 * time.Millisecond, AckReserve: 400 * time.Millisecond}))
	<-started
	drainAt = time.Now()
	r.cancel()

	if err := r.result(); err != nil {
		t.Errorf("Run = %v, want nil after a drain", err)
	}
	if after := <-cut; after < 300*time.Millisecond || after > 700*time.Millisecond {
		t.Errorf("the handler's ctx ended %s into the drain, want about 400ms: the deadline less the reserve", after)
	}
	if info := e.info(); info.AckFloor.Stream != 1 || info.NumAckPending != 0 {
		t.Errorf("ack floor, ack pending = %d, %d, want 1, 0: the write was acked in the reserve",
			info.AckFloor.Stream, info.NumAckPending)
	}
	waitSinkGoroutinesGone(t)
}

// TestDrain_StartsNoRetry guards that a drain during a retry's backoff
// returns at once, without the retry.
func TestDrain_StartsNoRetry(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		return all(len(msgs), sink.Retry("timeout"))
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{RetryBase: 5 * time.Second}))
	rec.waitCalls(t, 1)

	start := time.Now()
	if err := r.stop(); err != nil {
		t.Errorf("Run = %v, want nil after a drain", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Run took %s to drain, want it to stop waiting for the retry", took)
	}
	waitSinkGoroutinesGone(t)
	if n := rec.count(); n != 1 {
		t.Errorf("handler calls = %d, want 1", n)
	}
}

// TestDrain_WhileWaitingForMessages guards that an idle Sink drains at
// once instead of waiting out its pull.
func TestDrain_WhileWaitingForMessages(t *testing.T) {
	e := newEnv(t)
	e.stream()

	r := e.run(newSink(t, sink.Config{Handler: (&recorder{}).handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	e.waitInfo("a pull", func(i *jetstream.ConsumerInfo) bool { return i.NumWaiting > 0 })

	start := time.Now()
	if err := r.stop(); err != nil {
		t.Errorf("Run = %v, want nil after a drain", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Run took %s to drain while idle", took)
	}
	waitSinkGoroutinesGone(t)
}

// TestDrain_WhileParkedLetsGo guards that a Sink parked when its ctx ends
// stops sending InProgress, so what it held is redelivered once its ack
// deadline passes.
func TestDrain_WhileParkedLetsGo(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 500 * time.Millisecond})
	e.publish("1")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		return all(len(msgs), sink.Poison("bad-row"))
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	r.parked()

	// Held while parked...
	time.Sleep(1600 * time.Millisecond)
	if info := e.info(); info.Delivered.Consumer != 1 {
		t.Fatalf("deliveries while parked = %d, want 1", info.Delivered.Consumer)
	}
	// ...and let go once ctx ends.
	r.cancel()
	waitSinkGoroutinesGone(t)
	c, err := e.js.Consumer(context.Background(), testStream, testDurable)
	if err != nil {
		t.Fatal(err)
	}
	m, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatalf("Next: %v, want message 1 redelivered", err)
	}
	if md, _ := m.Metadata(); md.Sequence.Stream != 1 || md.NumDelivered != 2 {
		t.Errorf("got stream seq %d delivery %d, want message 1's second delivery", md.Sequence.Stream, md.NumDelivered)
	}
	_ = m.Ack()
}
