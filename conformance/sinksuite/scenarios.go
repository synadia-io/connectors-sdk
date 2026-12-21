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

package sinksuite

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/conformance/assert"
	"github.com/synadia-io/connectors-sdk/conformance/driver"
	"github.com/synadia-io/connectors-sdk/conformance/specschema"
)

// ackAfterWrite checks sink.md D-17 on ordinary messages: three messages
// are written and acked, each once and in stream order (D-18: order holds
// between batches). On the way, a best-effort check looks for an ack before
// its write: each poll reads the durable before the writes, so a message
// acked by the first read and not written by the second was acked first.
// Polls are 50ms apart, so this catches only an ack that comes long enough
// before its write; the proofs that don't depend on timing are the drain
// and kill scenarios' (package documentation).
func (s *Suite) ackAfterWrite(t *testing.T) {
	sc := s.setup(t, "ack-after-write", retryBudget)
	sc.startRunning()

	var want [][]byte
	var seqs []uint64
	for range 3 {
		p := sc.ordinary()
		seqs = append(seqs, sc.publish(p))
		want = append(want, p)
	}
	last := seqs[len(seqs)-1]

	sc.waitFor("the messages written and acked", waitLong, func() (bool, string) {
		info := sc.info()
		got := sc.writes()
		for i, seq := range seqs {
			if info.AckFloor.Stream >= seq && countWrites(got, want[i]) == 0 {
				t.Fatalf("the message at stream sequence %d is acked but not written (sink.md, D-17: "+
					"ack only after the write); writes %q, %s", seq, got, describe(info))
			}
		}
		done := info.AckFloor.Stream == last && info.NumAckPending == 0 && info.NumPending == 0
		return done, fmt.Sprintf("writes %q, %s", got, describe(info))
	})
	if got := sc.writes(); !equalWrites(got, want) {
		t.Errorf("writes %q, want %q: each message written once, in stream order (D-17, D-18)", got, want)
	}
}

// redeliveryAfterKill enforces the second half of sink.md D-17: a write
// can succeed and its ack still be lost when the process dies between the
// two, and the server then delivers the message again and the sink writes
// it a second time. The sink writes KillPayload and dies before the ack;
// the message stays unacked; a fresh run, as a supervisor would start,
// gets it again once its AckWait passes, writes it again and acks it. The
// message written and still unacked when the process died is also D-17's
// proof, independent of timing, that the sink doesn't ack before the write.
func (s *Suite) redeliveryAfterKill(t *testing.T) {
	if len(s.KillPayload) == 0 {
		t.Skip("Suite.KillPayload is not set: the sink has no way to die between a write and its ack")
	}
	sc := s.setup(t, "redelivery-after-kill", retryBudget)
	first := sc.startRunning()

	seq := sc.publish(s.KillPayload)
	first.WaitExit(t, waitLong)

	if got := sc.writes(); countWrites(got, s.KillPayload) != 1 {
		t.Fatalf("before the restart: writes %q, want the message written once before the process died", got)
	}
	if info := sc.info(); info.AckFloor.Stream >= seq || info.NumAckPending != 1 {
		t.Fatalf("the message at stream sequence %d is not held unacked after the process died between its "+
			"write and its ack; %s", seq, describe(info))
	}

	second := sc.start()
	sc.waitSettled(seq)
	if got := sc.writes(); countWrites(got, s.KillPayload) != 2 {
		t.Errorf("writes %q, want the message written twice: before the kill, and again when the server "+
			"delivered it again (sink.md, D-17)", got)
	}
	second.StopGraceful(t)
}

// parkStopsPulling enforces sink.md "Park", D-18 and D-19: a poison
// message parks the sink at once, without spending the retry budget, with
// the reason "<code> seq=<n>", n its stream sequence; a parked sink stops
// pulling, so the messages published behind it stay in the durable's
// num_pending, and it holds the poison message unacked and unwritten. The
// durable is watched for pullWindow, longer than a running sink goes
// without a pull request (sink.md, "Pulling"), so a parked sink that still
// pulled as it does while it runs is seen to.
func (s *Suite) parkStopsPulling(t *testing.T) {
	sc := s.setup(t, "park-stops-pulling", poisonBudget)
	sc.startRunning()
	first := sc.writeFirst()

	poison, parked := sc.parkOnPoison()

	later := [][]byte{sc.ordinary(), sc.ordinary()}
	for _, p := range later {
		sc.publish(p)
	}
	// The server acks a publish before it counts the message in the
	// durable's num_pending, so the count is waited for, and then held to.
	sc.waitFor("the messages behind the poison one counted in num_pending", waitLong, func() (bool, string) {
		info := sc.info()
		if info.Delivered.Stream > poison {
			t.Fatalf("delivered up to stream sequence %d, past the poison message at %d: a parked sink pulls "+
				"nothing (sink.md, \"Park\"); %s", info.Delivered.Stream, poison, describe(info))
		}
		return info.NumPending == uint64(len(later)), describe(info)
	})
	sc.hold(func(info *jetstream.ConsumerInfo) string {
		switch {
		case info.NumPending != uint64(len(later)):
			return fmt.Sprintf("num_pending %d, want %d: a parked sink pulls nothing (sink.md, \"Park\")",
				info.NumPending, len(later))
		case info.NumAckPending != 1 || info.AckFloor.Stream != poison-1:
			return "the poison message is not held unacked (sink.md, \"Park\")"
		}
		return ""
	})
	if got := sc.writes(); !equalWrites(got, [][]byte{first}) {
		t.Errorf("writes %q while parked, want only %q: neither the poison message nor those behind it",
			got, first)
	}

	var doc driver.StatusDoc
	if err := json.Unmarshal(sc.admin("status", nil).Data, &doc); err != nil {
		t.Fatalf("admin status: %v", err)
	}
	if doc.State != "parked" || doc.Reason != parked.Doc.Reason {
		t.Errorf("admin status: state %q, reason %q; want still parked with %q", doc.State, doc.Reason,
			parked.Doc.Reason)
	}
}

// skip enforces sink.md D-19's skip (admin.md): the key is the seq= of the
// park reason. Any other key is an error and the sink stays parked. That
// key terminates the message (+TERM, seen as the server's terminated
// advisory), so the durable never delivers it again, and the sink carries
// on as after a resume: the messages behind it are written. A sink that
// declares skip unsupported (Suite.SkipUnsupported) skips the scenario.
func (s *Suite) skip(t *testing.T) {
	if s.SkipUnsupported {
		t.Skip("Suite.SkipUnsupported: skip stays optional for a sink (spec/sink.md, D-19), and answering it " +
			"\"unsupported\" is not a conformance failure (spec/contract.md, \"park\")")
	}
	sc := s.setup(t, "skip", poisonBudget)
	sc.startRunning()
	first := sc.writeFirst()

	poison, parked := sc.parkOnPoison()
	later := [][]byte{sc.ordinary(), sc.ordinary()}
	var last uint64
	for _, p := range later {
		last = sc.publish(p)
	}

	if _, isErr := driver.AdminErr(sc.admin("skip", skipKey(poison+1))); !isErr {
		t.Errorf("skip with key %d, not the park reason's seq=%d: want an error (sink.md, D-19)", poison+1, poison)
	}
	var doc driver.StatusDoc
	if err := json.Unmarshal(sc.admin("status", nil).Data, &doc); err != nil {
		t.Fatalf("admin status: %v", err)
	}
	if doc.State != "parked" || doc.Reason != parked.Doc.Reason {
		t.Errorf("after a skip with the wrong key: state %q, reason %q; want still parked with %q",
			doc.State, doc.Reason, parked.Doc.Reason)
	}

	terms, err := assert.Collect(sc.nc, fmt.Sprintf("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.%s.%s",
		sc.tg.Stream, sc.tg.Durable))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(terms.Close)
	if err := sc.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	if desc, isErr := driver.AdminErr(sc.admin("skip", skipKey(poison))); isErr {
		t.Fatalf("skip with the park reason's seq=%d: %s", poison, desc)
	}
	sc.waitState("running")
	sc.waitWrites(append([][]byte{first}, later...)...)
	sc.waitSettled(last)

	if _, err := terms.WaitForAtLeast(1, waitLong); err != nil {
		t.Fatalf("no terminated advisory: the skipped message was not terminated (+TERM, sink.md D-19): %v", err)
	}
	var adv struct {
		StreamSeq  uint64 `json:"stream_seq"`
		Deliveries uint64 `json:"deliveries"`
	}
	if err := json.Unmarshal(terms.Messages()[0], &adv); err != nil {
		t.Fatalf("terminated advisory: %v", err)
	}
	if adv.StreamSeq != poison {
		t.Errorf("terminated the message at stream sequence %d, want the skipped one, %d", adv.StreamSeq, poison)
	}
	if adv.Deliveries != 1 {
		t.Errorf("the skipped message was delivered %d times, want once: held while parked, not handed back",
			adv.Deliveries)
	}
	if n := countWrites(sc.writes(), s.PoisonPayload); n != 0 {
		t.Errorf("the skipped message was written %d times, want never", n)
	}
}

// resume enforces sink.md D-18 and D-19's resume: a write that fails
// transiently is held and retried in process, with no nak and no pull,
// until the retry budget is spent, and only then does the sink park, on
// that message. A message published while it is held is neither delivered
// nor written, so no later batch is written while an earlier one is held.
// That message is published with more of the retry budget left than a
// running sink goes without a pull request (sink.md, "Pulling"), so a sink
// that still pulled as it does while it runs has pulled it by the park.
// A resume retries the held message, which is then written, and the sink
// pulls again and writes the message behind it.
//
// The held message is RetryPayload, or, with Suite.Outage, an ordinary
// payload published during an outage that ends just before the resume.
func (s *Suite) resume(t *testing.T) {
	sc := s.setup(t, "resume", retryBudget)
	sc.startRunning()
	// The retry budget is timed from the held message's publish, so the
	// sink reads the durable by then.
	first := sc.writeFirst()

	held, endOutage := s.RetryPayload, func() {}
	if s.Outage != nil {
		sc.waitPulling()
		end := s.Outage(t, sc.tg)
		if end == nil {
			t.Fatal("sinksuite: Suite.Outage returned no func to end the outage")
		}
		var once sync.Once
		endOutage = func() { once.Do(end) }
		t.Cleanup(endOutage)
		held = sc.ordinary()
	}

	deliveries := sc.info().Delivered.Consumer // the durable's, before the held message's
	published := time.Now()
	retry := sc.publish(held)
	sc.waitFor("the message delivered", waitLong, func() (bool, string) {
		info := sc.info()
		return info.Delivered.Stream >= retry, describe(info)
	})
	// Time for the sink to cut the held message's batch, well inside the
	// budget, so the batch doesn't hold the next message.
	time.Sleep(behindGap)
	after := sc.ordinary()
	last := sc.publish(after)
	for _, m := range sc.watch.Messages() {
		if m.Doc.State != "parked" {
			continue
		}
		if took := time.Since(published); took < sc.tg.RetryBudget {
			t.Fatalf("parked %s after the publish, before the %s retry budget was spent (sink.md, D-18); "+
				"reason %q", took.Round(time.Millisecond), sc.tg.RetryBudget, m.Doc.Reason)
		}
		t.Fatalf("the sink parked before the message behind the held one was published, so the " +
			"scenario can't check that nothing is pulled while a batch is held")
	}

	parked := sc.waitState("parked")
	if held := time.Since(published); held < sc.tg.RetryBudget {
		t.Errorf("parked %s after the publish, before the %s retry budget was spent (sink.md, D-18)",
			held, sc.tg.RetryBudget)
	}
	sc.checkReason(parked.Doc.Reason, retry)
	info := sc.info()
	if info.AckFloor.Stream >= retry || info.NumAckPending < 1 {
		t.Errorf("want the message held unacked (sink.md, D-18); %s", describe(info))
	}
	switch {
	case info.Delivered.Stream != retry:
		t.Errorf("the message published behind the held one was delivered: a sink pulls nothing while it "+
			"holds a batch (sink.md, D-18); %s", describe(info))
	case info.Delivered.Consumer != deliveries+1:
		t.Errorf("the held message was delivered %d times, want once: held and retried in process, never "+
			"handed back with a nak (sink.md, D-18); %s", info.Delivered.Consumer-deliveries, describe(info))
	}
	if got := sc.writes(); !equalWrites(got, [][]byte{first}) {
		t.Errorf("writes %q while the write fails, want only %q, written before it: no later batch is "+
			"written while an earlier one is held (sink.md, D-18)", got, first)
	}

	endOutage()
	if desc, isErr := driver.AdminErr(sc.admin("resume", nil)); isErr {
		t.Fatalf("resume: %s", desc)
	}
	sc.waitState("running")
	sc.waitWrites(first, held, after)
	sc.waitSettled(last)
}

// drain enforces sink.md "Drain" and lifecycle.md D-16: on SIGTERM a sink
// stops pulling and starts no new write, lets the write in flight finish,
// acks what was written, leaves the rest unacked, and exits 0 within 10
// seconds. The durable delivers nothing between the SIGTERM and the exit,
// and the messages published while the slow write is in flight are not
// written by this run; the next run writes them, and not the slow one
// again, since it was acked. The slow message still unacked a second into
// its write is also D-17's proof, independent of timing, that the sink
// doesn't ack before the write.
func (s *Suite) drain(t *testing.T) {
	if len(s.SlowPayload) == 0 {
		t.Skip("Suite.SlowPayload is not set: the sink has no way to slow a write down")
	}
	sc := s.setup(t, "drain", retryBudget)
	first := sc.startRunning()

	slow := sc.publish(s.SlowPayload)
	sc.waitFor("the slow message delivered", waitLong, func() (bool, string) {
		info := sc.info()
		return info.Delivered.Stream >= slow, describe(info)
	})
	time.Sleep(time.Second)
	if info := sc.info(); info.AckFloor.Stream >= slow {
		// The writes are read after the durable, so a message acked by
		// then and not written now was acked first.
		if countWrites(sc.writes(), s.SlowPayload) == 0 {
			t.Fatalf("the slow message is acked but not written, a second after its delivery (sink.md, D-17: "+
				"ack only after the write); %s", describe(info))
		}
		t.Fatalf("the slow message is written and acked a second after its delivery, so a SIGTERM can't land "+
			"during its write; SlowPayload's write must take longer; %s", describe(info))
	}

	later := [][]byte{sc.ordinary(), sc.ordinary()}
	var last uint64
	for _, p := range later {
		last = sc.publish(p)
	}
	delivered := sc.info().Delivered.Stream
	signalled := time.Now()
	first.StopGraceful(t)
	t.Logf("exited 0 %s after SIGTERM", time.Since(signalled).Round(time.Millisecond))

	if info := sc.info(); info.Delivered.Stream != delivered {
		t.Errorf("delivered up to stream sequence %d at the SIGTERM, %d at the exit: a draining sink stops "+
			"pulling (sink.md, \"Drain\"); %s", delivered, info.Delivered.Stream, describe(info))
	}

	if got := sc.writes(); !equalWrites(got, [][]byte{s.SlowPayload}) {
		t.Errorf("writes %q after the drain, want only the write in flight, finished (sink.md, \"Drain\")", got)
	}
	if info := sc.info(); info.AckFloor.Stream != slow {
		t.Errorf("want the write in flight acked and nothing after it (sink.md, \"Drain\"); %s", describe(info))
	}

	second := sc.start()
	sc.waitWrites(append([][]byte{s.SlowPayload}, later...)...)
	sc.waitSettled(last)
	second.StopGraceful(t)
}

// sinkCursor enforces status.md D-7 and sink.md "Status": a sink on a
// durable reports num_pending and ack_pending in its status cursor,
// whether parked or not, and every status document validates against
// status.schema.json. The cursor is checked once the sink has written a
// message, so it has bound the durable: the harness publishes the first
// document, running, before the sink reads it.
func (s *Suite) sinkCursor(t *testing.T) {
	sc := s.setup(t, "sink-cursor", poisonBudget)
	sc.startRunning()
	sch := specschema.Compile(t, "status.schema.json")

	check := func(what string, raw []byte) {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: status document is not JSON: %v\n%s", what, err, raw)
		}
		if err := sch.Validate(doc); err != nil {
			t.Errorf("%s: status document fails status.schema.json: %v\n%s", what, err, raw)
		}
		cursor, ok := doc["cursor"].(map[string]any)
		if !ok {
			t.Errorf("%s: cursor is %v, want num_pending and ack_pending (status.md, D-7)\n%s",
				what, doc["cursor"], raw)
			return
		}
		for _, k := range []string{"num_pending", "ack_pending"} {
			if _, ok := cursor[k]; !ok {
				t.Errorf("%s: cursor has no %s (status.md, D-7)\n%s", what, k, raw)
			}
		}
	}

	first := sc.ordinary()
	sc.publish(first)
	sc.waitWrites(first)
	check("running, admin status", sc.admin("status", nil).Data)

	_, parked := sc.parkOnPoison()
	check("parked, status subject", parked.Raw)
	check("parked, admin status", sc.admin("status", nil).Data)

	for i, m := range sc.watch.Messages() {
		var doc map[string]any
		if err := json.Unmarshal(m.Raw, &doc); err != nil {
			t.Fatalf("status document %d is not JSON: %v\n%s", i, err, m.Raw)
		}
		if err := sch.Validate(doc); err != nil {
			t.Errorf("status document %d fails status.schema.json: %v\n%s", i, err, m.Raw)
		}
	}
}
