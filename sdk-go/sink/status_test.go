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

// TestStatus_ReportsTheDurablesCounts guards spec/sink.md's "Status": the
// cursor carries the durable's num_pending and ack_pending, refreshed
// while running and while parked, and the Sink's counters are reported
// from the start.
func TestStatus_ReportsTheDurablesCounts(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3", "4", "5")

	release := make(chan struct{})
	rec := &recorder{}
	handler := func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
		rec.handle(ctx, msgs)
		<-release
		return all(len(msgs), sink.Poison("bad-row"))
	}
	r := e.run(newSink(t, sink.Config{
		Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 2, MaxAge: 100 * time.Millisecond,
	}, sink.Tuning{StatusInterval: 50 * time.Millisecond}))
	rec.waitCalls(t, 1)

	waitCursor(t, e, 3, 2)
	doc := e.rt.Status.Snapshot()
	for _, name := range []string{
		"written", "filtered", "retried", "parked", "skipped", "ack_errors", "progress_errors", "pull_errors",
	} {
		if _, ok := doc.Counters[name]; !ok {
			t.Errorf("counters = %v, want %q reported", doc.Counters, name)
		}
	}

	close(release)
	if got := r.parked(); got != "bad-row seq=1" {
		t.Fatalf("reason = %q, want bad-row seq=1", got)
	}
	e.publish("6")
	waitCursor(t, e, 4, 2)
}

// waitCursor waits until the status cursor reports numPending and
// ackPending.
func waitCursor(t *testing.T, e *env, numPending, ackPending int64) {
	t.Helper()
	waitFor(t, "the cursor", func() bool {
		c := e.rt.Status.Snapshot().Cursor
		return c != nil && c.NumPending != nil && c.AckPending != nil &&
			*c.NumPending == numPending && *c.AckPending == ackPending
	})
	if c := e.rt.Status.Snapshot().Cursor; c.BehindMs != nil || c.Backfill != nil {
		t.Errorf("cursor = %+v, want only num_pending and ack_pending", c)
	}
}

// TestStatus_CursorZeroedWhenTheDurableIsGone guards that a consumer-gone
// park, which holds nothing, doesn't leave the deleted durable's last counts
// in the status cursor.
func TestStatus_CursorZeroedWhenTheDurableIsGone(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3", "4", "5")

	release := make(chan struct{})
	rec := &recorder{}
	handler := func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
		out := rec.handle(ctx, msgs)
		<-release
		return out
	}
	r := e.run(newSink(t, sink.Config{
		Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 2, MaxAge: 100 * time.Millisecond,
	}, sink.Tuning{StatusInterval: 50 * time.Millisecond, GoneAfter: 200 * time.Millisecond}))
	rec.waitCalls(t, 1)
	waitCursor(t, e, 3, 2)

	if err := e.js.DeleteConsumer(context.Background(), testStream, testDurable); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}
	close(release)
	if got := r.parked(); got != "consumer-gone" {
		t.Fatalf("reason = %q, want consumer-gone", got)
	}
	waitCursor(t, e, 0, 0)
}
