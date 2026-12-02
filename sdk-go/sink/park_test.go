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
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestPull_DeletedDurableParks guards consumer-gone: a durable deleted
// under the Sink parks it with a reason that names no message, and resume
// sets the durable up again.
func TestPull_DeletedDurableParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	rec.waitCalls(t, 1)
	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })

	if err := e.js.DeleteConsumer(context.Background(), testStream, testDurable); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}
	if got := r.parked(); got != "consumer-gone" {
		t.Fatalf("reason = %q, want consumer-gone", got)
	}
	if err := r.s.Skip(r.ctx, r.rt, "1"); err == nil {
		t.Error("Skip on consumer-gone: error = nil, want one, since the reason names no message")
	}

	// Resume sets the durable up again; created anew, it starts over.
	r.resume()
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[1], []uint64{1}) {
		t.Errorf("after resume, batch = %v, want [1] from the recreated durable", got[1])
	}
}

// TestPull_DeletedStreamParks guards that a stream deleted under an idle
// Sink, its durable with it, parks consumer-gone instead of pulling into no
// responders for ever, and that resume sets the durable up again, which
// finds no stream to read.
func TestPull_DeletedStreamParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	rec.waitCalls(t, 1)
	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })

	if err := e.js.DeleteStream(context.Background(), testStream); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	if got := r.parked(); got != "consumer-gone" {
		t.Fatalf("reason = %q, want consumer-gone", got)
	}
	r.resume()
	if got := r.parked(); got != "stream-not-found" {
		t.Errorf("after resume, reason = %q, want stream-not-found: no stream, and none to create", got)
	}
}

// TestAck_DeletedStreamParks guards a stream deleted while a batch is
// written: the acks find it gone, rather than parking ack-failed for ever,
// and resume creates the stream and the durable again from the templates.
func TestAck_DeletedStreamParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	deleted := make(chan struct{})
	rec := &recorder{decide: func(call int, msgs []sink.Message) []sink.Outcome {
		if call == 0 {
			<-deleted
		}
		return all(len(msgs), sink.Written())
	}}
	durable := spec(jetstream.ConsumerConfig{})
	durable.CreateStream = &jetstream.StreamConfig{Subjects: []string{"s.>"}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: durable, MaxCount: 1},
		sink.Tuning{GoneAfter: 200 * time.Millisecond}))
	rec.waitCalls(t, 1)
	if err := e.js.DeleteStream(context.Background(), testStream); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	close(deleted)
	if got := r.parked(); got != "consumer-gone" {
		t.Fatalf("reason = %q, want consumer-gone", got)
	}

	r.resume()
	waitFor(t, "the stream, created again", func() bool {
		_, err := e.js.Stream(context.Background(), testStream)
		return err == nil
	})
	e.waitInfo("the durable, created again", func(*jetstream.ConsumerInfo) bool { return true })
	e.publish("2")
	rec.waitCalls(t, 2)
	if m := rec.call(1); len(m) != 1 || string(m[0].Data) != "2" {
		t.Errorf("after resume, batch = %+v, want the message published to the new stream", m)
	}
}

// TestPull_MissingDurableAnswersNoResponders guards the path where no pull
// is pending when the durable goes: the next pull gets no responders, which
// parks only once it has lasted GoneAfter and consumer info confirms it.
func TestPull_MissingDurableAnswersNoResponders(t *testing.T) {
	e := newEnv(t)
	e.stream()

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{GoneAfter: 300 * time.Millisecond})
	sink.WrapConsumer(s, func(c jetstream.Consumer) jetstream.Consumer {
		// Gone between setup and the first pull.
		if err := e.js.DeleteConsumer(context.Background(), testStream, testDurable); err != nil {
			t.Errorf("DeleteConsumer: %v", err)
		}
		return c
	})
	start := time.Now()
	r := e.run(s)
	if got := r.parked(); got != "consumer-gone" {
		t.Fatalf("reason = %q, want consumer-gone", got)
	}
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Errorf("parked after %s, want no sooner than GoneAfter (300ms): no responders alone is not proof", took)
	}
}

// TestAck_DeletedDurableParks guards that a durable deleted while a batch
// is written is found through its acks, which get no responders, rather
// than parking as ack-failed a minute later.
func TestAck_DeletedDurableParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	deleted := make(chan struct{})
	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		<-deleted
		return all(len(msgs), sink.Written())
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{GoneAfter: 200 * time.Millisecond}))
	rec.waitCalls(t, 1)
	if err := e.js.DeleteConsumer(context.Background(), testStream, testDurable); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}
	close(deleted)
	if got := r.parked(); got != "consumer-gone" {
		t.Errorf("reason = %q, want consumer-gone", got)
	}
}

// TestPull_ShortNoRespondersReadsNoConsumerInfo guards that no responders,
// which a durable answers with during a leader election exactly as a
// missing one does, has no consumer info read until it has lasted
// GoneAfter.
func TestPull_ShortNoRespondersReadsNoConsumerInfo(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{GoneAfter: time.Second, StatusInterval: time.Hour})
	w := wrapWith(t, s)
	w.failFetches(errNoResponders, errNoResponders) // over in about 20ms
	r := e.run(s)

	rec.waitCalls(t, 1)
	r.running()
	if n := w.infos.Load(); n != 0 {
		t.Errorf("consumer info read %d times after a short no-responders streak, want 0", n)
	}
}

// TestPull_NoRespondersIsNotConsumerGone guards that a no-responders streak
// longer than GoneAfter has consumer info read, and that the Sink carries
// on, without parking, when consumer info finds the durable: a leader
// election, not a deletion.
func TestPull_NoRespondersIsNotConsumerGone(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{GoneAfter: 300 * time.Millisecond, StatusInterval: time.Hour})
	w := wrapWith(t, s)
	// Backoffs of 20, 40, 80, 160 and 320ms: the streak has lasted
	// GoneAfter by the 5th failure, and certainly by the 6th.
	w.failFetches(errNoResponders, errNoResponders, errNoResponders, errNoResponders, errNoResponders,
		errNoResponders)
	r := e.run(s)

	rec.waitCalls(t, 1)
	r.running()
	if n := w.infos.Load(); n == 0 {
		t.Error("consumer info never read, want it read once no responders lasted GoneAfter")
	}
}

// TestPull_ConsumerDeletedIsChecked guards that a pull the server ends with
// "consumer deleted" has consumer info read at once, and that the Sink
// carries on when the durable is there.
func TestPull_ConsumerDeletedIsChecked(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1},
		sink.Tuning{GoneAfter: time.Hour, StatusInterval: time.Hour})
	w := wrapWith(t, s)
	w.failFetches(jetstream.ErrConsumerDeleted)
	r := e.run(s)

	rec.waitCalls(t, 1)
	r.running()
	if n := w.infos.Load(); n != 1 {
		t.Errorf("consumer info read %d times, want 1", n)
	}
}

// TestResume_RetriesTheParkedMessage guards resume after a poison park:
// the message that parked the Sink is handed to the Handler again.
func TestResume_RetriesTheParkedMessage(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		return all(len(msgs), sink.Poison("bad-row"))
	}}
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
	if got := r.parked(); got != "bad-row seq=1" {
		t.Fatalf("reason = %q, want bad-row seq=1", got)
	}

	rec.setDecide(nil)
	r.resume()
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[1], []uint64{1}) {
		t.Errorf("after resume, batch = %v, want [1]", got[1])
	}
	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
}

// TestSkip_TerminatesTheParkedMessage guards D-19's skip: only the park
// reason's seq= is accepted as the key, and skip terminates that message,
// so the durable never delivers it again, then carries on as resume does.
func TestSkip_TerminatesTheParkedMessage(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 500 * time.Millisecond})
	e.publish("1", "2", "3")

	rec := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
		out := all(len(msgs), sink.Written())
		for i, m := range msgs {
			if m.Seq == 2 {
				out[i] = sink.Poison("bad-row")
			}
		}
		return out
	}}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 3, MaxAge: 100 * time.Millisecond,
	}))
	if got := r.parked(); got != "bad-row seq=2" {
		t.Fatalf("reason = %q, want bad-row seq=2", got)
	}

	for _, key := range []string{"3", "02", " 2", "2 ", "+2", ""} {
		if err := r.s.Skip(r.ctx, r.rt, key); err == nil {
			t.Errorf("Skip(%q) error = nil, want one: the key is the reason's seq=2", key)
		}
	}

	advisories, err := e.obs.SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED." + testStream + "." + testDurable)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = advisories.Unsubscribe() }()
	if err := e.obs.Flush(); err != nil {
		t.Fatal(err)
	}

	r.skip("2")
	adv, err := advisories.NextMsg(waitTimeout)
	if err != nil {
		t.Fatalf("no terminated advisory: %v; the skip must send +TERM, not an ack", err)
	}
	var terminated struct {
		StreamSeq uint64 `json:"stream_seq"`
	}
	if err := json.Unmarshal(adv.Data, &terminated); err != nil || terminated.StreamSeq != 2 {
		t.Errorf("terminated advisory %s, want stream_seq 2", adv.Data)
	}
	got := rec.waitCalls(t, 2)
	if !slices.Equal(got[1], []uint64{3}) {
		t.Errorf("after skip, batch = %v, want [3]: 2 terminated, 3 written again", got[1])
	}
	e.waitInfo("every message settled", func(i *jetstream.ConsumerInfo) bool {
		return i.AckFloor.Stream == 3 && i.NumAckPending == 0 && i.NumPending == 0
	})
	if got := counter(e.rt, "skipped"); got != 1 {
		t.Errorf("skipped = %d, want 1", got)
	}

	// Several AckWaits later the terminated message has not come back.
	time.Sleep(1600 * time.Millisecond)
	if info := e.info(); info.Delivered.Consumer != 3 {
		t.Errorf("deliveries = %d, want 3: the skipped message was redelivered", info.Delivered.Consumer)
	}
	for _, c := range rec.seqs()[1:] {
		if slices.Contains(c, 2) {
			t.Errorf("a call after the skip was handed %v, want message 2 gone", c)
		}
	}
	if err := r.s.Skip(r.ctx, r.rt, "2"); err == nil {
		t.Error("Skip while running: error = nil, want one")
	}
}

// TestResume_IsANoOp guards that Resume only records: it returns at once,
// whatever state the Sink is in.
func TestResume_IsANoOp(t *testing.T) {
	s, err := sink.New(sink.Config{Handler: (&recorder{}).handle, Subject: "c.x", MaxCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(context.Background(), nil); err != nil {
		t.Errorf("Resume = %v, want nil", err)
	}
	if err := s.Skip(context.Background(), nil, "1"); err == nil {
		t.Error("Skip on a Sink that never parked: error = nil, want one")
	}
}
