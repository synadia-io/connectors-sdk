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

// Package sinksuite is the sink part of the contract suite: scenarios that
// hold a sink on a durable to spec/sink.md, driving its binary as a black
// box over the nex launch contract. conformance/sink_test.go runs them
// against the fixture, testconn, in sink mode, and a connector's own sink
// imports this package and runs the same scenarios against itself:
//
//	func TestSinkContract(t *testing.T) {
//	    sinksuite.Run(t, sinksuite.Suite{
//	        Bin:           driver.Build(t, "."),
//	        Config:        func(tg sinksuite.Target) any { return myConfig(tg) },
//	        PoisonPayload: []byte(`...`),
//	        RetryPayload:  []byte(`...`), // or Outage
//	        ReadBack:      readMyWrites,
//	    })
//	}
//
// A sink's binary has no payload whose write fails transiently unless it
// carries test logic for one. Its test can set Outage instead of
// RetryPayload: the resume scenario then has the test take the sink's
// external system away, for example through a proxy in front of it, and
// give it back before the resume.
//
// Each scenario starts its own embedded NATS server (natsenv), creates the
// stream and the durable the sink reads (explicit acks, an AckWait of two
// seconds so that what a dead process held is redelivered within the
// scenario, and an unlimited MaxDeliver), then starts the sink with the
// config document Suite.Config returns. The sink binds the durable it finds,
// as a sink on sdk-go/sink does. The scenarios read the durable's consumer
// info, the sink's status documents and admin endpoints, and what
// Suite.ReadBack returns, and assert what spec/sink.md requires, citing the
// section:
//
//   - ack after write (D-17): messages are written and acked, each once
//     and in stream order, and a poll looks for one acked before its write,
//     on a best-effort basis (see below);
//   - redelivery after a kill (D-17): a sink that dies between a write and
//     its ack has the message redelivered after a restart, and writes it
//     again;
//   - park stops pulling ("Park", D-18, D-19): a poison message parks the
//     sink at once, without spending the retry budget, with the reason
//     "<code> seq=<n>"; it is held unacked, and messages published behind
//     it stay in the durable's num_pending;
//   - skip (D-19): a skip with any key but that seq= is an error; one with
//     it terminates the message (+TERM) and the messages behind it are
//     written;
//   - resume (D-18, D-19): a batch failing transiently is held, without a
//     nak and without pulling the message published behind it, until the
//     retry budget is spent, then parks; a resume retries it, and it is
//     written before the message behind it;
//   - drain ("Drain", lifecycle.md D-16): a SIGTERM during a slow write
//     exits 0 within 10 seconds, the write lands and is acked, nothing more
//     is pulled or written, and the next run writes what the drain left
//     unacked;
//   - sink cursor ("Status", status.md D-7): the status documents, running
//     and parked, carry num_pending and ack_pending and validate against
//     status.schema.json.
//
// That a message is never acked before its write is proven, independently
// of timing, only by the drain scenario (the slow message is still unacked
// a second into its write) and the kill scenario (the message written
// before the process died is still unacked). The ack after write
// scenario's poll catches an ack only when it comes long enough before the
// write, so a connector that skips both of those scenarios has no such
// proof.
//
// That a sink pulls nothing, parked or holding a batch, is seen only over
// a window. The park and resume scenarios watch the durable for longer
// than the second a running sink may leave it without a pull request
// (sink.md, "Pulling"), so a sink whose pull loop still runs is seen to
// pull. A sink that pulled less often once it should have stopped would
// not be, and no window rules that out. The scenarios rely on that rule
// and don't check it: a sink that leaves the durable without a pull
// request for longer than a second while it runs is not failed for it.
//
// The status schema is read through specschema, so a suite run from
// another module sets CONFORMANCE_SPEC_DIR (conformance/README.md).
package sinksuite

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/conformance/driver"
	"github.com/synadia-io/connectors-sdk/conformance/natsenv"
)

// Suite is a sink under test: its binary, how to configure it for a
// scenario, the payloads that make it fail, and how to read back what it
// wrote.
type Suite struct {
	// Bin is the sink's binary, such as driver.Build returns. Required.
	Bin string

	// Config returns the config document that runs the sink against tg: it
	// reads tg.Durable on tg.Stream, filtered to tg.Subject, with
	// tg.RetryBudget as its retry budget, and writes where ReadBack reads
	// for tg. The scenarios expect a message to be written as soon as it is
	// delivered, in a batch of only what the stream held by then, so the
	// document sets batch limits that don't hold a batch open waiting for
	// more messages (on sdk-go/sink, MaxAge 0). Required.
	Config func(tg Target) any

	// Payload returns the n-th ordinary payload a scenario publishes, n
	// counting from 1: one the sink writes at once. Nil means "msg-<n>".
	// The payloads must differ from each other and from the trigger
	// payloads below.
	Payload func(n int) []byte

	// PoisonPayload is a payload the sink's external system never accepts:
	// the sink parks on it at once, without spending its retry budget
	// (D-18). Required.
	PoisonPayload []byte

	// RetryPayload is a payload whose write fails transiently, so the sink
	// holds and retries it until its retry budget is spent and then parks,
	// until an admin resume; the write after the resume succeeds. Set
	// exactly one of RetryPayload and Outage.
	RetryPayload []byte

	// Outage starts an outage of the sink's external system for tg, during
	// which every write the sink makes fails transiently, and returns a
	// func that ends it. Set exactly one of RetryPayload and Outage: the
	// resume scenario needs one way to fail a write, and with both it
	// would leave one of them untried.
	//
	// The resume scenario calls Outage once the sink has written a first
	// message and has a pull request waiting on the durable, so that the
	// outage cuts the sink's writes, not what the sink sets up before it
	// reads. It then publishes an ordinary payload as the held message, in
	// place of RetryPayload, and calls end just before the admin resume, so
	// the write after the resume succeeds. If the scenario fails first, end
	// is called when it ends. end is called once.
	//
	// Two things are required of the sink and the outage:
	//
	//   - A write during the outage fails well inside Target.RetryBudget,
	//     a few seconds, so the sink retries it more than once before it
	//     parks. The scenario tells a park that spent the budget from one
	//     that came at once only by its timing: a write that hangs until a
	//     timeout longer than the budget, or that the sink's client library
	//     retries internally for longer, is one attempt, and a sink that
	//     parks at once on its failure would pass.
	//   - Once it is set up, the sink keeps a pull request waiting on the
	//     durable, a long poll, as a sink on sdk-go/sink does. The outage
	//     starts only when the durable shows one; otherwise the wait for it
	//     times out and the scenario fails.
	Outage func(t testing.TB, tg Target) (end func())

	// KillPayload is a payload the sink writes and then dies (SIGKILL)
	// before it acks the message, on its first delivery only: delivered
	// again, after a restart, it is written and acked as usual. ReadBack
	// must show the repeated write as a second entry. Empty skips the
	// "redelivery after a kill" scenario, for a sink with no way to die
	// between a write and its ack, and with it one of the two proofs that
	// the sink doesn't ack before the write (package documentation).
	KillPayload []byte

	// SkipUnsupported declares that the sink doesn't offer skip, and answers
	// every skip with an error. skip stays optional for a sink
	// (spec/sink.md, D-19), and answering it "unsupported" is not a
	// conformance failure (spec/contract.md, "park"), so the "skip" scenario
	// is skipped.
	SkipUnsupported bool

	// SlowPayload is a payload whose write starts as soon as the message is
	// delivered and takes several seconds (testconn: five), so a SIGTERM
	// sent a second after the delivery lands while the write is in flight.
	// It must still finish within the time the sink lets a write in flight
	// run during a drain: on sdk-go/sink, the Handler's ctx ends 6.75
	// seconds after the SIGTERM. Empty skips the "drain" scenario, for a
	// sink with no way to slow a write down, and with it the other proof
	// that the sink doesn't ack before the write.
	SlowPayload []byte

	// ReadBack returns the payloads of the messages the sink has written
	// for tg so far, as published, in the order it wrote them, a repeated
	// write as another entry. It is called while the sink runs, so it
	// returns only writes that are complete. Required.
	ReadBack func(t testing.TB, tg Target) [][]byte
}

// Target is what one scenario runs the sink against.
type Target struct {
	// Name is unique to this run of the scenario, to name what the sink
	// writes to, such as a table, so that no run sees another's writes.
	Name string

	// Dir is a directory for this run of the scenario, removed after it.
	Dir string

	// Stream, Subject and Durable are the stream, the durable's filter
	// subject and the durable the sink reads. The scenario creates both
	// the stream and the durable before it starts the sink.
	Stream  string
	Subject string
	Durable string

	// RetryBudget is the retry budget the sink is configured with.
	RetryBudget time.Duration
}

// The scenarios' timings, short so the suite stays fast.
const (
	// ackWait is the durable's AckWait: how soon what a dead process held
	// is redelivered.
	ackWait = 2 * time.Second
	// pullGap is the longest a running sink that holds no message leaves
	// the durable without a pull request (sink.md, "Pulling"). A sink that
	// should have stopped pulling, and whose pull loop still runs, sends a
	// request within it, so a scenario that holds a sink to pulling nothing
	// watches the durable for longer than this.
	pullGap = time.Second
	// behindGap is how long after the held message's delivery the resume
	// scenario publishes the message behind it. A sink whose batches hold
	// more than one message may pull once more right after the delivery,
	// for what the stream already holds (sdk-go/sink does, with MaxAge 0),
	// and a message that pull brought would be part of the held batch, not
	// pulled while it is held. A second, so that a stall of the sink's
	// process doesn't carry that pull past the publish.
	behindGap = time.Second
	// retryBudget is Target.RetryBudget: short, so the resume scenario
	// spends it quickly. That scenario publishes the message behind the
	// held one behindGap into the budget and reads the durable when the
	// sink parks, so it watches the held batch for the rest of the budget:
	// pullGap, and a second over it for a stall of the sink's process.
	retryBudget = behindGap + pullGap + time.Second
	// poisonBudget is Target.RetryBudget in the scenarios that park on a
	// poison message: long, so a park that spent the budget, rather than
	// coming at once (D-18), is told apart from one that didn't by a wide
	// margin, whatever the machine's speed.
	poisonBudget = 10 * time.Second
	// pullWindow is how long a scenario watches the durable to see that a
	// parked sink pulls nothing: pullGap, and a second and a half over it
	// for a stall of the sink's process.
	pullWindow = pullGap + 1500*time.Millisecond
	// waitLong bounds a wait for something the sink does, generously, so
	// that a slow machine doesn't fail the suite.
	waitLong = 15 * time.Second
	// adminTimeout bounds an admin request (admin.md: the harness's own
	// default deadline is 5s).
	adminTimeout = 5 * time.Second
)

// Run runs every scenario as a subtest of t, each against its own NATS
// server and its own run of the sink.
func Run(t *testing.T, s Suite) {
	t.Helper()
	switch {
	case s.Bin == "":
		t.Fatal("sinksuite: Suite.Bin is not set")
	case s.Config == nil:
		t.Fatal("sinksuite: Suite.Config is not set")
	case s.ReadBack == nil:
		t.Fatal("sinksuite: Suite.ReadBack is not set")
	case len(s.PoisonPayload) == 0:
		t.Fatal("sinksuite: Suite.PoisonPayload is not set")
	case len(s.RetryPayload) == 0 && s.Outage == nil:
		t.Fatal("sinksuite: neither Suite.RetryPayload nor Suite.Outage is set")
	case len(s.RetryPayload) > 0 && s.Outage != nil:
		t.Fatal("sinksuite: Suite.RetryPayload and Suite.Outage are both set: set one, the resume scenario " +
			"fails a write one way")
	}
	if s.Payload == nil {
		s.Payload = func(n int) []byte { return fmt.Appendf(nil, "msg-%d", n) }
	}
	for _, sc := range []struct {
		name string
		run  func(*Suite, *testing.T)
	}{
		{"ack after write", (*Suite).ackAfterWrite},
		{"redelivery after a kill", (*Suite).redeliveryAfterKill},
		{"park stops pulling", (*Suite).parkStopsPulling},
		{"skip", (*Suite).skip},
		{"resume", (*Suite).resume},
		{"drain", (*Suite).drain},
		{"sink cursor", (*Suite).sinkCursor},
	} {
		t.Run(sc.name, func(t *testing.T) { sc.run(&s, t) })
	}
}

// scenario is one run of a scenario: its NATS server, the durable the sink
// reads, and the sink's status.
type scenario struct {
	t     *testing.T
	suite *Suite
	tg    Target

	srv   *natsenv.Server
	nc    *nats.Conn
	js    jetstream.JetStream
	cons  jetstream.Consumer
	id    driver.Identity
	root  string
	watch *driver.StatusWatcher

	runs int // the sink's runs so far
	n    int // the ordinary payloads published so far
}

// setup starts a NATS server and creates the stream and the durable, for a
// sink with the retry budget budget.
func (s *Suite) setup(t *testing.T, name string, budget time.Duration) *scenario {
	t.Helper()
	srv, err := natsenv.Start(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Shutdown)
	nc, err := srv.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	tg := Target{
		Name:        name + "-" + unique(t),
		Dir:         t.TempDir(),
		Stream:      "SINKSUITE",
		Subject:     "sinksuite.in",
		Durable:     "sinksuite",
		RetryBudget: budget,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: tg.Stream, Subjects: []string{tg.Subject},
	}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	cons, err := js.CreateConsumer(ctx, tg.Stream, jetstream.ConsumerConfig{
		Durable:       tg.Durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    -1,
		FilterSubject: tg.Subject,
	})
	if err != nil {
		t.Fatalf("create durable: %v", err)
	}

	id := driver.Identity{ConnectorID: "sinksuite-" + name}
	return &scenario{
		t: t, suite: s, tg: tg,
		srv: srv, nc: nc, js: js, cons: cons,
		id:    id,
		root:  driver.AdminRoot("default", id.ConnectorID),
		watch: driver.WatchStatus(t, nc, "default", id.ConnectorID),
	}
}

// unique returns a short random string.
func unique(t *testing.T) string {
	t.Helper()
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// start runs the sink with the scenario's config document. If the test
// fails, however it does, the run's output is logged when the test ends.
func (sc *scenario) start() *driver.Proc {
	sc.t.Helper()
	p := driver.SpawnWithConfig(sc.t, sc.suite.Bin, sc.srv.URL, sc.id, sc.suite.Config(sc.tg), nil)
	sc.runs++
	run := sc.runs
	sc.t.Cleanup(func() {
		if sc.t.Failed() {
			sc.t.Logf("sink output, run %d:\n%s", run, p.Output())
		}
	})
	return p
}

// startRunning runs the sink and waits for its first status document,
// running.
func (sc *scenario) startRunning() *driver.Proc {
	sc.t.Helper()
	p := sc.start()
	sc.waitState("running")
	return p
}

// writeFirst publishes an ordinary message, waits until the sink has
// written and acked it, and returns its payload. The sink then reads the
// durable: the harness publishes the first status document, running, before
// the sink has bound it. A scenario that times the sink from a publish
// calls writeFirst before that publish, so the time the sink takes to set
// up isn't counted.
func (sc *scenario) writeFirst() []byte {
	sc.t.Helper()
	p := sc.ordinary()
	sc.waitSettled(sc.publish(p))
	sc.waitWrites(p)
	return p
}

// parkOnPoison publishes the poison payload and waits for the park, which
// comes at once, without spending the retry budget (sink.md, D-18). The
// park is allowed half the budget, so on a slow machine the margin is
// seconds, while a park that spent the budget comes after all of it. The
// park is timed from the publish, so the caller has the sink write a
// message first. It returns the poison message's stream sequence and the
// parked document.
func (sc *scenario) parkOnPoison() (uint64, driver.StatusMsg) {
	sc.t.Helper()
	published := time.Now()
	seq := sc.publish(sc.suite.PoisonPayload)
	parked := sc.waitState("parked")
	if took := time.Since(published); took >= sc.tg.RetryBudget/2 {
		sc.t.Errorf("parked %s after the poison message was published, want at once, without spending the "+
			"%s retry budget (sink.md, D-18); reason %q", took.Round(time.Millisecond), sc.tg.RetryBudget,
			parked.Doc.Reason)
	}
	sc.checkReason(parked.Doc.Reason, seq)
	return seq, parked
}

// waitState waits for a status document in state, and returns it.
func (sc *scenario) waitState(state string) driver.StatusMsg {
	sc.t.Helper()
	return sc.watch.WaitFor(sc.t, waitLong, func(d driver.StatusDoc) bool { return d.State == state })
}

// ordinary returns the next ordinary payload.
func (sc *scenario) ordinary() []byte {
	sc.n++
	return sc.suite.Payload(sc.n)
}

// publish publishes payload to the stream and returns its stream sequence.
func (sc *scenario) publish(payload []byte) uint64 {
	sc.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ack, err := sc.js.Publish(ctx, sc.tg.Subject, payload)
	if err != nil {
		sc.t.Fatalf("publish: %v", err)
	}
	return ack.Sequence
}

// info returns the durable's consumer info.
func (sc *scenario) info() *jetstream.ConsumerInfo {
	sc.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := sc.cons.Info(ctx)
	if err != nil {
		sc.t.Fatalf("consumer info: %v", err)
	}
	return info
}

// writes returns what the sink has written.
func (sc *scenario) writes() [][]byte {
	sc.t.Helper()
	return sc.suite.ReadBack(sc.t, sc.tg)
}

// admin sends a request to one of the sink's admin endpoints (admin.md).
func (sc *scenario) admin(endpoint string, body []byte) *nats.Msg {
	sc.t.Helper()
	return driver.AdminRequest(sc.t, sc.nc, sc.root, endpoint, body, adminTimeout)
}

// skipKey returns the body of a skip request for the key seq, in decimal
// (D-19).
func skipKey(seq uint64) []byte {
	b, _ := json.Marshal(map[string]string{"key": strconv.FormatUint(seq, 10)})
	return b
}

// waitFor polls cond until it reports done, or fails the test after
// timeout with what cond last described.
func (sc *scenario) waitFor(what string, timeout time.Duration, cond func() (done bool, state string)) {
	sc.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		done, state := cond()
		if done {
			return
		}
		if time.Now().After(deadline) {
			sc.t.Fatalf("%s: not within %s; %s", what, timeout, state)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitWrites waits until the sink has written want, exactly, in order.
func (sc *scenario) waitWrites(want ...[]byte) {
	sc.t.Helper()
	sc.waitFor("writes", waitLong, func() (bool, string) {
		got := sc.writes()
		return equalWrites(got, want), fmt.Sprintf("writes %q, want %q", got, want)
	})
}

// waitSettled waits until the durable has acked every message up to and
// including seq and holds none unacked.
func (sc *scenario) waitSettled(seq uint64) {
	sc.t.Helper()
	sc.waitFor("acks", waitLong, func() (bool, string) {
		info := sc.info()
		return info.AckFloor.Stream >= seq && info.NumAckPending == 0, describe(info)
	})
}

// waitPulling waits until the sink has a pull request waiting on the
// durable: it has bound the durable, so what it sets up before it reads is
// done. The harness publishes the first status document, running, before
// that.
func (sc *scenario) waitPulling() {
	sc.t.Helper()
	sc.waitFor("a pull request waiting on the durable", waitLong, func() (bool, string) {
		info := sc.info()
		return info.NumWaiting > 0, fmt.Sprintf("num_waiting %d, %s", info.NumWaiting, describe(info))
	})
}

// hold checks the durable for pullWindow, failing the test as soon as
// check reports a problem.
func (sc *scenario) hold(check func(*jetstream.ConsumerInfo) string) {
	sc.t.Helper()
	deadline := time.Now().Add(pullWindow)
	for {
		info := sc.info()
		if problem := check(info); problem != "" {
			sc.t.Fatalf("%s; %s", problem, describe(info))
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// describe summarises the durable's consumer info for a failure message.
func describe(info *jetstream.ConsumerInfo) string {
	return fmt.Sprintf("durable: ack floor %d, delivered %d (consumer seq %d), num_pending %d, ack_pending %d",
		info.AckFloor.Stream, info.Delivered.Stream, info.Delivered.Consumer, info.NumPending, info.NumAckPending)
}

// reasonPattern is a park reason that names a message (D-19):
// "<code> seq=<n>", the code one or more codes of lowercase ASCII letters,
// digits and "-" joined by "/".
var reasonPattern = regexp.MustCompile(`^[a-z0-9-]+(?:/[a-z0-9-]+)* seq=([0-9]+)$`)

// checkReason fails the test unless reason is "<code> seq=<seq>" (D-19).
func (sc *scenario) checkReason(reason string, seq uint64) {
	sc.t.Helper()
	m := reasonPattern.FindStringSubmatch(reason)
	if m == nil {
		sc.t.Errorf("park reason %q is not \"<code> seq=<n>\", the code built from lowercase ASCII letters, "+
			"digits and '-' joined by '/' (sink.md, D-19)", reason)
		return
	}
	if m[1] != strconv.FormatUint(seq, 10) {
		sc.t.Errorf("park reason %q names seq=%s, want the message at stream sequence %d (D-19)", reason, m[1], seq)
	}
}

func equalWrites(a, b [][]byte) bool { return slices.EqualFunc(a, b, bytes.Equal) }

func countWrites(ws [][]byte, p []byte) int {
	n := 0
	for _, w := range ws {
		if bytes.Equal(w, p) {
			n++
		}
	}
	return n
}
