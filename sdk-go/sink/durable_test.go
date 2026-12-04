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
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestDurable_CreatedUnlimitedFromItsDeliverPolicy guards the durable a
// Sink creates: explicit acks, an unlimited MaxDeliver (spec/sink.md's
// MaxDeliver caveat), and the connector's start position.
func TestDurable_CreatedUnlimitedFromItsDeliverPolicy(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("before")

	rec := &recorder{}
	s := newSink(t, sink.Config{
		Handler:  rec.handle,
		Consumer: spec(jetstream.ConsumerConfig{DeliverPolicy: jetstream.DeliverNewPolicy}),
		MaxCount: 1,
	})
	e.run(s)

	waitFor(t, "the durable", func() bool {
		_, err := e.js.Consumer(context.Background(), testStream, testDurable)
		return err == nil
	})
	cfg := e.info().Config
	if cfg.MaxDeliver != -1 {
		t.Errorf("MaxDeliver = %d, want -1 (unlimited)", cfg.MaxDeliver)
	}
	if cfg.AckPolicy != jetstream.AckExplicitPolicy {
		t.Errorf("AckPolicy = %s, want explicit", cfg.AckPolicy)
	}
	if cfg.DeliverPolicy != jetstream.DeliverNewPolicy {
		t.Errorf("DeliverPolicy = %s, want new", cfg.DeliverPolicy)
	}

	e.publish("after")
	if got := rec.waitCalls(t, 1); !slices.Equal(got[0], []uint64{2}) {
		t.Errorf("first batch = %v, want [2]: a DeliverNew durable skips the message before it", got[0])
	}
}

// TestDurable_HeadersOnlyIsRefused guards that a durable which strips
// payloads parks the Sink instead of handing the Handler empty messages.
func TestDurable_HeadersOnlyIsRefused(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{HeadersOnly: true, AckPolicy: jetstream.AckExplicitPolicy})

	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	if got := r.parked(); got != "durable-incompatible" {
		t.Errorf("reason = %q, want durable-incompatible", got)
	}
	if err := r.s.Skip(r.ctx, r.rt, "1"); err == nil {
		t.Error("Skip on a park that names no message: error = nil, want one")
	}
}

// TestDurable_MissingStreamParks guards that a setup failure parks with a
// code, not the error's text.
func TestDurable_MissingStreamParks(t *testing.T) {
	e := newEnv(t)
	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	if got := r.parked(); got != "stream-not-found" {
		t.Errorf("reason = %q, want stream-not-found", got)
	}
}

// TestBatch_ClampedToMaxAckPending guards that a batch never holds more
// messages than the durable lets be unacked at once.
func TestBatch_ClampedToMaxAckPending(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 2})
	e.publish("1", "2", "3", "4", "5")

	rec := &recorder{}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 5, MaxAge: 200 * time.Millisecond,
	}))
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 5 })

	var got []uint64
	for _, c := range rec.seqs() {
		if len(c) > 2 {
			t.Errorf("a batch of %d messages, want at most MaxAckPending 2", len(c))
		}
		got = append(got, c...)
	}
	if !slices.Equal(got, []uint64{1, 2, 3, 4, 5}) {
		t.Errorf("written = %v, want 1..5 in order", got)
	}
}

// TestBatch_FilledAcrossPullsBeyondMaxRequestExpires guards that a batch
// waits its whole MaxAge for more messages, over several short pulls, even
// when the durable caps one pull's wait (MaxRequestExpires) and size
// (MaxRequestBatch) well below the batch's.
func TestBatch_FilledAcrossPullsBeyondMaxRequestExpires(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{
		AckPolicy: jetstream.AckExplicitPolicy, MaxRequestExpires: 100 * time.Millisecond, MaxRequestBatch: 2,
	})

	rec := &recorder{}
	s := newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 5, MaxAge: 5 * time.Second,
	})
	w := wrapWith(t, s)
	e.run(s)
	waitFor(t, "the first pull", func() bool { return len(w.pulls()) > 0 })

	start := time.Now()
	for i := range 5 {
		if i > 0 {
			time.Sleep(150 * time.Millisecond)
		}
		e.publish("m")
	}
	got := rec.waitCalls(t, 1)
	if !slices.Equal(got[0], []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("first batch = %v, want all five messages, published over %s", got[0], time.Since(start))
	}
	for _, n := range w.pulls() {
		if n > 2 {
			t.Errorf("a pull asked for %d messages, want at most MaxRequestBatch 2", n)
		}
	}
}

// TestBatch_CutAtMaxBytes guards that the Sink cuts a batch at MaxBytes
// itself, carrying the message that doesn't fit into the next batch.
func TestBatch_CutAtMaxBytes(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("aaaa", "bbbb", "cccc", "dddd", "eeee")

	rec := &recorder{}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 10, MaxBytes: 10, MaxAge: 300 * time.Millisecond,
	}))
	got := rec.waitCalls(t, 3)
	want := [][]uint64{{1, 2}, {3, 4}, {5}}
	if !slices.EqualFunc(got[:3], want, slices.Equal) {
		t.Errorf("batches = %v, want %v (10 bytes each at most)", got, want)
	}
}

// TestBatch_OversizeFirstMessageAdmitted guards that a message larger than
// MaxBytes is written, alone, instead of stalling the Sink.
func TestBatch_OversizeFirstMessageAdmitted(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish(strings.Repeat("x", 50), "abc")

	rec := &recorder{}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 10, MaxBytes: 10, MaxAge: 100 * time.Millisecond,
	}))
	got := rec.waitCalls(t, 2)
	if !slices.EqualFunc(got[:2], [][]uint64{{1}, {2}}, slices.Equal) {
		t.Errorf("batches = %v, want [[1] [2]]", got)
	}
}

// TestBatch_MaxAgeZeroTakesWhatIsAvailable guards MaxAge 0: a batch takes
// the messages already available, up to MaxCount, without waiting for more.
func TestBatch_MaxAgeZeroTakesWhatIsAvailable(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3")

	rec := &recorder{}
	e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 10}))
	if got := rec.waitCalls(t, 1); !slices.Equal(got[0], []uint64{1, 2, 3}) {
		t.Errorf("first batch = %v, want [1 2 3]: every message already available", got[0])
	}
}

// TestKeepalive_FromReceipt guards that a message is kept from redelivery
// from the moment it arrives, while its batch waits out MaxAge, not only
// once the batch is complete.
func TestKeepalive_FromReceipt(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 600 * time.Millisecond})
	e.publish("m")

	rec := &recorder{}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 10, MaxAge: 2 * time.Second,
	}))
	got := rec.waitCalls(t, 1)
	if !slices.Equal(got[0], []uint64{1}) {
		t.Errorf("first batch = %v, want [1] once", got[0])
	}
	info := e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
	if info.Delivered.Consumer != 1 {
		t.Errorf("deliveries = %d, want 1: the message was redelivered while its batch filled",
			info.Delivered.Consumer)
	}
}

// TestKeepalive_DuringLongRetry guards D-18's progress rule: a batch held
// through retries far longer than AckWait is not redelivered.
func TestKeepalive_DuringLongRetry(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 600 * time.Millisecond})
	e.publish("1", "2", "3")

	start := time.Now()
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		if time.Since(start) < 2500*time.Millisecond {
			return all(len(msgs), sink.Retry("unavailable"))
		}
		return all(len(msgs), sink.Written())
	}}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 100 * time.Millisecond,
	}))
	info := e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 3 })
	if info.Delivered.Consumer != 3 {
		t.Errorf("deliveries = %d, want 3: a held message was redelivered", info.Delivered.Consumer)
	}
	for _, c := range rec.seqs() {
		if !slices.Equal(c, []uint64{1, 2, 3}) {
			t.Errorf("a call was handed %v, want every attempt to be [1 2 3]", c)
		}
	}
}

// TestKeepalive_Interval guards the InProgress interval: a third of the
// shorter of AckWait and the smallest BackOff entry.
func TestKeepalive_Interval(t *testing.T) {
	for _, tt := range []struct {
		name string
		cfg  jetstream.ConsumerConfig
		want time.Duration
	}{
		{"ack wait", jetstream.ConsumerConfig{AckWait: 30 * time.Second}, 10 * time.Second},
		{"smallest backoff", jetstream.ConsumerConfig{
			AckWait: 30 * time.Second, BackOff: []time.Duration{9 * time.Second, 3 * time.Second, 12 * time.Second},
		}, time.Second},
		{"backoff above ack wait", jetstream.ConsumerConfig{
			AckWait: 6 * time.Second, BackOff: []time.Duration{9 * time.Second},
		}, 2 * time.Second},
		{"none reported", jetstream.ConsumerConfig{}, 10 * time.Second},
	} {
		if got := sink.KeepaliveInterval(tt.cfg); got != tt.want {
			t.Errorf("%s: interval = %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestAck_WrittenAndFilteredAreAcked guards D-17's two acks: a written
// message and one that causes no write are both acked, and counted apart.
func TestAck_WrittenAndFilteredAreAcked(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1", "2", "3")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		for i, m := range msgs {
			if m.Seq == 2 {
				out[i] = sink.Filtered()
			}
		}
		return out
	}}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 200 * time.Millisecond,
	}))
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool {
		return i.AckFloor.Stream == 3 && i.NumAckPending == 0 && i.NumPending == 0
	})
	if w, f := counter(e.rt, "written"), counter(e.rt, "filtered"); w != 2 || f != 1 {
		t.Errorf("written, filtered = %d, %d, want 2, 1", w, f)
	}
	first := rec.call(0)
	if !slices.Equal(seqsOf(first), []uint64{1, 2, 3}) {
		t.Fatalf("first batch = %v, want [1 2 3]", seqsOf(first))
	}
	if string(first[0].Data) != "1" || first[0].Subject != "s.x" {
		t.Errorf("first message = %+v, want subject s.x and data 1", first[0])
	}
}

// TestAck_FailingForAWindowParks guards the ack-failed park: written
// messages whose acks keep failing park the Sink with a reason that names
// no message, stay held with InProgress, and are acked, not written again,
// on resume.
func TestAck_FailingForAWindowParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 600 * time.Millisecond})
	e.publish("1", "2")

	rec := &recorder{}
	s := newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 2, MaxAge: 100 * time.Millisecond,
	}, sink.Tuning{AckTimeout: 50 * time.Millisecond, AckFailWindow: 500 * time.Millisecond})
	w := wrapWith(t, s)
	w.failAcks(-1)
	r := e.run(s)

	if got := r.parked(); got != "ack-failed" {
		t.Fatalf("reason = %q, want ack-failed", got)
	}
	if got := counter(e.rt, "ack_errors"); got < 2 {
		t.Errorf("ack_errors = %d, want every unconfirmed ack counted before the park", got)
	}
	if err := s.Skip(r.ctx, r.rt, "1"); err == nil {
		t.Error("Skip on ack-failed: error = nil, want one, since the reason names no message")
	}
	before := w.progress.Load()
	waitFor(t, "InProgress while parked", func() bool { return w.progress.Load() >= before+8 })
	if info := e.info(); info.NumAckPending != 2 || info.Delivered.Consumer != 2 {
		t.Errorf("ack pending, deliveries = %d, %d, want 2, 2: held and not redelivered",
			info.NumAckPending, info.Delivered.Consumer)
	}

	w.failAcks(0)
	r.resume()
	e.waitInfo("the acks", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 2 })
	if n := rec.count(); n != 1 {
		t.Errorf("handler calls = %d, want 1: resume acks what was written without writing it again", n)
	}
	e.publish("3")
	if got := rec.waitCalls(t, 2); !slices.Equal(got[1], []uint64{3}) {
		t.Errorf("after resume, batch = %v, want [3]", got[1])
	}
}

// TestAck_OneTimeoutDoesNotPark guards that a single ack lost to a leader
// move is retried, not parked on.
func TestAck_OneTimeoutDoesNotPark(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{AckFailWindow: 5 * time.Second})
	w := wrapWith(t, s)
	w.failAcks(1)
	r := e.run(s)

	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
	r.running()
	if n := rec.count(); n != 1 {
		t.Errorf("handler calls = %d, want 1", n)
	}
	if got := counter(e.rt, "ack_errors"); got != 1 {
		t.Errorf("ack_errors = %d, want 1: the timed-out ack shows in the status", got)
	}
}

// TestDurable_HeadersOnlyAfterSetupParks guards that a durable that starts
// delivering headers only after setup, edited in place or replaced by one
// that does, parks durable-incompatible rather than handing the Handler an
// empty payload to write and ack.
func TestDurable_HeadersOnlyAfterSetupParks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, e *env)
	}{
		{"edited-in-place", func(t *testing.T, e *env) {
			setHeadersOnly(t, e, true)
		}},
		{"replaced", func(t *testing.T, e *env) {
			if err := e.js.DeleteConsumer(context.Background(), testStream, testDurable); err != nil {
				t.Fatalf("DeleteConsumer: %v", err)
			}
			e.durable(jetstream.ConsumerConfig{
				AckPolicy: jetstream.AckExplicitPolicy, HeadersOnly: true, DeliverPolicy: jetstream.DeliverNewPolicy,
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.stream()
			e.publish("1")

			release := make(chan struct{})
			rec := &recorder{}
			handler := func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
				out := rec.handle(ctx, msgs)
				if rec.count() == 1 {
					<-release
				}
				return out
			}
			r := e.run(newSink(t, sink.Config{
				Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1,
			}, sink.Tuning{StatusInterval: time.Hour}))
			rec.waitCalls(t, 1)

			tc.change(t, e) // while the first message is being written
			close(release)
			e.publish("payload-2")

			if got := r.parked(); got != "durable-incompatible" {
				t.Fatalf("reason = %q, want durable-incompatible", got)
			}
			if n := rec.count(); n != 1 {
				t.Errorf("Handler calls = %d, want 1: the payload-less delivery was handed on (%v)", n, rec.seqs())
			}
			if tc.name != "edited-in-place" {
				return
			}
			// Fixed and resumed, the message comes back with its payload.
			setHeadersOnly(t, e, false)
			r.resume()
			rec.waitCalls(t, 2)
			if m := rec.call(1)[0]; m.Seq != 2 || string(m.Data) != "payload-2" {
				t.Errorf("after the fix, Handler got seq=%d %q, want seq=2 \"payload-2\"", m.Seq, m.Data)
			}
		})
	}
}

// setHeadersOnly edits HeadersOnly on the live durable.
func setHeadersOnly(t *testing.T, e *env, on bool) {
	t.Helper()
	cfg := e.info().Config
	cfg.HeadersOnly = on
	if _, err := e.js.UpdateConsumer(context.Background(), testStream, cfg); err != nil {
		t.Fatalf("UpdateConsumer: %v", err)
	}
}

// TestDurable_StoredHeadersOnlyMessagesAreHandedOn guards the other side: a
// stream can store messages that another stream republished headers only,
// with an empty payload and a Nats-Msg-Size header, and a durable that
// delivers payloads hands them on like any other message.
func TestDurable_StoredHeadersOnlyMessagesAreHandedOn(t *testing.T) {
	e := newEnv(t)
	e.stream()
	storeWithoutPayload(t, e)

	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	rec.waitCalls(t, 1)
	if m := rec.call(0)[0]; len(m.Data) != 0 || m.Header.Get(nats.MsgSize) != "7" {
		t.Errorf("Handler got %q with Nats-Msg-Size %q, want the stored copy: empty, size 7",
			m.Data, m.Header.Get(nats.MsgSize))
	}
	e.waitInfo("the message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
	select {
	case err := <-r.done:
		r.done = nil
		t.Fatalf("parked %q on a message the stream stores without a payload", reasonOf(t, err))
	default:
	}
}

// TestBatch_TinyMaxAgeTakesWhatIsAvailable guards that a MaxAge too short to
// wait out takes the messages already available in one batch, as MaxAge 0
// does, rather than one message per batch.
func TestBatch_TinyMaxAgeTakesWhatIsAvailable(t *testing.T) {
	const n = 200
	for _, maxAge := range []time.Duration{2 * time.Millisecond, 5 * time.Millisecond} {
		t.Run(maxAge.String(), func(t *testing.T) {
			e := newEnv(t)
			e.stream()
			payloads := make([]string, n)
			for i := range payloads {
				payloads[i] = "m"
			}
			e.publish(payloads...)

			rec := &recorder{}
			e.run(newSink(t, sink.Config{
				Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1000, MaxAge: maxAge,
			}))
			e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == n })
			if calls := len(rec.seqs()); calls != 1 {
				t.Errorf("MaxAge %v: %d Handler calls for %d available messages, want 1", maxAge, calls, n)
			}
		})
	}
}

// TestKeepalive_FollowsALoweredAckWait guards that the InProgress interval
// follows an AckWait lowered on the live durable, so what the Sink holds is
// not redelivered, here to another reader of the durable.
func TestKeepalive_FollowsALoweredAckWait(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second})

	holdUntil := time.Now().Add(3 * time.Second)
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		if time.Now().Before(holdUntil) {
			return all(len(msgs), sink.Retry("unavailable"))
		}
		return all(len(msgs), sink.Written())
	}}
	e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 100 * time.Millisecond, RetryBudget: time.Minute,
	}, sink.Tuning{StatusInterval: 50 * time.Millisecond}))

	// Set up with InProgress every 10s; AckWait now gives a held message
	// 600ms.
	cfg := e.info().Config
	cfg.AckWait = 600 * time.Millisecond
	if _, err := e.js.UpdateConsumer(context.Background(), testStream, cfg); err != nil {
		t.Fatalf("UpdateConsumer: %v", err)
	}
	time.Sleep(200 * time.Millisecond) // a few status intervals
	e.publish("1", "2", "3")
	rec.waitCalls(t, 1) // held

	c, err := e.js.Consumer(context.Background(), testStream, testDurable)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Fetch(3, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var got []uint64
	for m := range b.Messages() {
		md, _ := m.Metadata()
		got = append(got, md.Sequence.Stream)
	}
	if len(got) > 0 {
		t.Errorf("another reader of the durable got the held messages %v", got)
	}
}

// TestAck_NATSOutageDoesNotPark guards that acks failing while NATS itself
// is away don't count toward the ack-failed window: they go out once the
// connection is back, and the Sink carries on without an operator.
func TestAck_NATSOutageDoesNotPark(t *testing.T) {
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := startServer(t, &opts)
	e := envOn(t, srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(20*time.Millisecond))
	e.stream()
	e.publish("1")
	opts.Port = srv.Addr().(*net.TCPAddr).Port

	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	h := func(_ context.Context, msgs []sink.Message) []sink.Outcome {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return all(len(msgs), sink.Written())
	}
	r := e.run(newSink(t, sink.Config{Handler: h, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{AckTimeout: 100 * time.Millisecond, AckFailWindow: time.Second}))

	<-entered
	srv.Shutdown()
	srv.WaitForShutdown()
	close(release)              // the write is done; its ack has to reach NATS
	time.Sleep(2 * time.Second) // an outage longer than AckFailWindow

	startServer(t, &opts)
	waitFor(t, "the reconnect", func() bool { return e.obs.IsConnected() && e.nc.IsConnected() })
	e.waitInfo("the ack applied", func(i *jetstream.ConsumerInfo) bool {
		return i.AckFloor.Stream == 1 && i.NumAckPending == 0
	})
	e.publish("2")
	e.waitInfo("the next message written and acked", func(i *jetstream.ConsumerInfo) bool {
		return i.AckFloor.Stream == 2
	})
	select {
	case err := <-r.done:
		r.done = nil
		t.Fatalf("parked %q (ack_errors=%d) by an outage of NATS itself", reasonOf(t, err), counter(e.rt, "ack_errors"))
	default:
	}
}

// storeWithoutPayload has the test stream store a message another stream
// republished headers only: an empty payload and Nats-Msg-Size 7.
func storeWithoutPayload(t *testing.T, e *env) {
	t.Helper()
	ctx := context.Background()
	if _, err := e.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "ORIGIN", Subjects: []string{"origin.>"},
		RePublish: &jetstream.RePublish{Source: "origin.>", Destination: "s.copy.>", HeadersOnly: true},
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if _, err := e.js.Publish(ctx, "origin.x", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

// TestDurable_HeadersOnlyCheckFailingParks guards that a delivery without
// its payload, whose durable's config can't be read to tell why, parks
// durable-unavailable rather than being given back and pulled again, which
// would spend a delivery on it each time until a finite MaxDeliver drops it.
func TestDurable_HeadersOnlyCheckFailingParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	storeWithoutPayload(t, e)

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{StatusInterval: time.Hour})
	w := wrapWith(t, s)
	w.failInfo.Store(true)
	r := e.run(s)

	if got := r.parked(); got != "durable-unavailable" {
		t.Fatalf("reason = %q, want durable-unavailable", got)
	}
	time.Sleep(500 * time.Millisecond)
	if n := rec.count(); n != 0 {
		t.Errorf("Handler calls = %d, want 0", n)
	}
	if d := e.info().Delivered.Consumer; d != 1 {
		t.Errorf("deliveries = %d, want 1: the message was pulled again", d)
	}
}
