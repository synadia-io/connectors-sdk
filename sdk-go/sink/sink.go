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

// Package sink is the consume loop of a sink: a connector that reads
// messages from NATS and writes them to an external system (spec/sink.md).
// The connector supplies a Handler that writes a batch; the Sink reads the
// messages, batches them, acks, retries, parks and drains as spec/sink.md
// requires, and plugs into the harness as three hooks.
//
// The hooks are fixed before runtime.Main loads the config document, so a
// connector builds its Sink with NewFunc, whose func turns the loaded config
// into a Config on the first Run. The func gets that Run's Runtime, so the
// Handler it builds can reach the connection or add counters of its own to
// the status publisher:
//
//	cfg := &Config{} // the connector's own, filled in by Main
//	s := sink.NewFunc(func(rt *runtime.Runtime) (sink.Config, error) {
//	    w, err := newWriter(cfg, rt.Status)
//	    if err != nil {
//	        return sink.Config{}, err
//	    }
//	    return sink.Config{
//	        Handler:  w.Write,
//	        Consumer: jsresource.ConsumerSpec{Stream: cfg.Stream, Durable: cfg.Durable},
//	        MaxCount: cfg.BatchCount, MaxBytes: cfg.BatchBytes, MaxAge: cfg.BatchAge,
//	    }, nil
//	})
//	os.Exit(runtime.Main(name, version, cfg, caps, runtime.Hooks{
//	    Run: s.Run, Resume: s.Resume, Skip: s.Skip,
//	}))
//
// A func that fails, or a Config that New would refuse, parks the Sink with
// "config-invalid"; a resume calls the func again. A connector whose Config
// is known before Main uses New instead.
//
// # Reading
//
// A sink reads a durable JetStream pull consumer (Config.Consumer) or a core
// NATS subscription (Config.Subject). The durable is created or validated
// with jsresource.EnsureConsumer: one the Sink creates has an unlimited
// MaxDeliver, and one that delivers headers only is refused. A batch is
// filled over successive short pulls until it holds Config.MaxCount
// messages or Config.MaxBytes bytes of payload, or Config.MaxAge has passed
// since its first message, so the batch age is not capped by the durable's
// MaxRequestExpires, and no pull asks for more than its MaxRequestBatch. The
// Sink cuts the batch at MaxBytes itself, always admitting its first
// message, so one message larger than MaxBytes is a batch of its own rather
// than a pull that never completes; a message that doesn't fit starts the
// next batch, as does one that arrives after the batch's age has passed.
// A pull lasts until the server ends it, so no message the server sends is
// left behind by a client that stopped waiting. MaxCount is clamped to the
// durable's MaxAckPending, since every message of a batch is unacked until
// it is written. One batch is in flight at a time.
//
// # Writing and acking (D-17)
//
// The Handler gets the batch in stream order and returns an Outcome per
// message: Written, Filtered (no write is needed, such as a message a
// transform dropped), Retry (a transient failure) or Poison (the external
// system will never accept it). A written or filtered message is acked
// (DoubleAck, each on its own context) only after the Handler has returned,
// so a message is never acked before its write. Acks run at most 16 at a
// time, so a large batch takes a while to ack. A message whose write
// succeeded but whose ack was lost is delivered and written again, so the
// Handler's writes must be safe to repeat.
//
// The Handler bounds each write itself, through its ctx or a timeout of its
// own: the Sink checks the retry budget only between calls, so a write that
// hangs holds its batch, with the status still running, until it returns.
//
// # Hold and retry (D-18)
//
// A batch with Retry outcomes is held: never nak'd, and nothing new is
// pulled while it is held, so stream order holds between batches through an
// outage. It is retried in process, with a backoff from 200ms doubling to
// 30s, handing the Handler only the messages not yet done, in stream order.
// The retry budget bounds a batch that makes no progress: an attempt that
// writes at least one held message restarts the budget and the backoff, so
// a throttled write that gets a little further each time is not parked.
// By default the batch is treated as order-dependent: a message after the
// first one that failed counts as not written, whatever its Outcome, and is
// written again with the rest. Config.Unordered keeps each message's own
// outcome instead, for writes that don't depend on order. Every message the
// Sink holds, from the moment it is received until it is acked or
// terminated, is kept from redelivery with InProgress, sent every third of
// the shorter of the durable's AckWait and its smallest BackOff entry.
//
// # Park, resume and skip (D-19)
//
// Run parks, by returning runtime.Park, when the batch has been failing for
// longer than Config.RetryBudget, with the reason
// "retry-budget-spent/<code> seq=<n>", n being the first held message, in
// stream order, still failing; on a Poison outcome at once, with
// "<code> seq=<n>", n being the first poison message; with "ack-failed" when
// acks have failed for a minute while connected to NATS; and with
// "consumer-gone" when the durable, or its stream, was deleted. A durable
// answers no responders both while it is missing and during a leader
// election, so only consumer info, read once
// no responders has lasted a few seconds or the server ended a pull because
// the durable was deleted, decides that it is gone. Setting the durable up
// again, on the next Run, creates it, and its stream, when Config.Consumer
// allows. A durable that can't be set up parks at once on a definitive
// answer, with "durable-incompatible", "durable-denied" or
// "stream-not-found"; any other failure, such as a timeout during a leader
// election, is retried and parks "durable-unavailable" only once it has
// lasted RetryBudget. A subscription that fails parks "subscribe-failed".
//
// A pull fails transiently on no responders, a timeout, a leader change or
// a lost connection, and is retried with a backoff, so an outage of NATS
// itself heals without an operator. A pull that won't succeed by waiting
// parks at once: "pull-denied" when the credential may not send it, and
// "pull-rejected" when the server refuses it otherwise, as for a bad
// request or a durable whose limits were lowered under the Sink; the next
// Run sets the durable up again. On core NATS a subscription the credential
// may not make parks "subscribe-denied". The error itself goes to the log: a
// reason is built from codes alone, never from a message or an error's
// text. While parked the Sink keeps sending InProgress for what it holds and
// keeps reporting status.
//
// Resume and Skip only check and record what the operator asked for, since
// the harness runs them under the admin request's deadline; Run, entered
// again, does the work. A resume acks the held messages already written,
// retries the rest in stream order with a fresh budget, and then pulls
// again. Skip's key must be the park reason's seq=, in decimal: Run then
// terminates that message (+TERM) and carries on as after a resume.
//
// # Drain
//
// When Run's ctx is done, the Sink stops pulling and starts no new write or
// retry. A Handler call in flight finishes: its ctx is cancelled only one
// second before the harness's drain deadline
// (runtime.Runtime.ShutdownContext), which leaves that second for acking
// what it wrote. Everything else is left unacked, without a nak, for the
// server to redeliver once its ack deadline passes.
//
// # Core NATS
//
// On a core NATS subscription, batching, hold and retry, park and skip work
// as on a durable, but there is nothing to ack and nothing is redelivered:
// a message's seq is the Sink's own receive counter, starting at 1 in each
// process, and skip drops the message.
//
// # Status
//
// On a durable the Sink reads consumer info every 10 seconds, parked or
// not, and reports num_pending and ack_pending in the status cursor
// (status.Publisher.SetPending); on core NATS it leaves the cursor null. It
// counts "written", "filtered", "retried" (messages handed to the Handler
// again), "parked" and "skipped", and the failures it rides out without
// parking: "ack_errors" (acks and terminations the server didn't confirm),
// "progress_errors" (InProgress acks that failed to send) and "pull_errors"
// (pulls that failed), so that a failure shows in the status before it
// parks the Sink, if it ever does. All are reported from the first Run, at
// 0. The connector adds its own counters with rt.Status.Add.
package sink

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/status"
	"github.com/synadia-io/connectors-sdk/sdk-go/subject"
)

// DefaultRetryBudget is the retry budget when Config.RetryBudget is zero.
const DefaultRetryBudget = 5 * time.Minute

// Handler writes a batch to the external system and returns one Outcome
// per message, in the order of msgs, which is stream order. A missing
// Outcome, or the zero Outcome, is a bug in the Handler, and the Sink parks
// on that message with the code "no-outcome"; a Handler that panics parks
// the Sink on the batch's first message with "handler-panic".
//
// ctx is cancelled only a second before the harness's drain deadline, not
// when the drain begins, so a write in flight can finish and be acked. The
// Handler must bound each write itself, through ctx or its own timeout: the
// retry budget is checked only between calls, so a write that hangs holds
// its batch until it returns. The Handler must not modify msgs: on a retry
// it is handed the same messages again.
type Handler func(ctx context.Context, msgs []Message) []Outcome

// Message is a message the Sink hands to its Handler.
type Message struct {
	Subject string
	Header  nats.Header
	Data    []byte

	// Seq names the message in a park reason and is the skip key: its
	// stream sequence on a durable, or the Sink's receive counter on core
	// NATS, which starts at 1 in each process.
	Seq uint64

	// Stream, Domain and Timestamp come from the message's metadata on a
	// durable (jetstream.MsgMetadata): the stream that stores the message,
	// the JetStream domain the metadata names, empty when it names none,
	// and the time the server stored the message. With Seq they identify
	// the stored message, the same on every delivery of it, so a Handler
	// can derive from them the name of what it writes, such as an object
	// key or a document id, and a repeated write reuses it (D-17). The
	// timestamp tells apart two messages stored at the same sequence of a
	// stream that was deleted and created again. On core NATS they are
	// empty and zero.
	Stream    string
	Domain    string
	Timestamp time.Time
}

// Outcome is what the Handler did with one message. Build one with
// Written, Filtered, Retry or Poison.
type Outcome struct {
	kind outcomeKind
	code string
}

type outcomeKind uint8

const (
	kindNone outcomeKind = iota
	kindWritten
	kindFiltered
	kindRetry
	kindPoison
)

// Written reports that the external system durably accepted the message's
// write. The message is acked.
func Written() Outcome { return Outcome{kind: kindWritten} }

// Filtered reports that the message causes no write, such as one a
// transform dropped. The message is acked and counted as filtered.
func Filtered() Outcome { return Outcome{kind: kindFiltered} }

// Retry reports a transient failure: the message is held and written
// again. code names the cause in the park reason should the retry budget
// run out: one or more codes joined by "/", each of lowercase ASCII
// letters, digits and "-" (spec/sink.md, D-19), such as "timeout". It must
// not carry message data or error text. An invalid code is replaced by
// "write-failed".
func Retry(code string) Outcome { return Outcome{kind: kindRetry, code: code} }

// Poison reports a message the external system will never accept. The
// Sink parks at once, with code as the reason's code: the same rules as for
// Retry, and an invalid code is replaced by "write-rejected".
func Poison(code string) Outcome { return Outcome{kind: kindPoison, code: code} }

// Config is what a connector tells a Sink. Set Consumer for a sink on a
// durable, or Subject for one on core NATS. The batch limits have no
// defaults: a connector sets its own, and MaxCount 1 writes one message at a
// time.
type Config struct {
	// Handler writes a batch. Required.
	Handler Handler

	// Consumer is the durable to read, created from Consumer.Create when it
	// doesn't exist (jsresource.EnsureConsumer), with Consumer.DeliverNew or
	// Consumer.Create.DeliverPolicy as its start position. A durable the
	// Sink creates has an unlimited MaxDeliver: Create.MaxDeliver must be 0
	// or -1. A durable that delivers headers only is refused.
	Consumer jsresource.ConsumerSpec

	// Subject is the subject a sink on core NATS subscribes to, a literal
	// or a pattern, and Queue its queue group, if any.
	Subject string
	Queue   string

	// MaxCount is the most messages a batch holds; at least 1. It is
	// clamped to the durable's MaxAckPending.
	MaxCount int

	// MaxBytes is the most payload bytes a batch holds; 0 means no limit.
	// A batch's first message is admitted whatever its size.
	MaxBytes int

	// MaxAge is how long a batch waits for more messages after its first.
	// 0, or anything up to 5ms, means it takes only the messages already
	// available.
	MaxAge time.Duration

	// RetryBudget is how long a batch is retried without progress before
	// the Sink parks, and how long setting up the durable is retried; 0
	// means DefaultRetryBudget.
	RetryBudget time.Duration

	// Unordered keeps each message's own Written or Filtered outcome when an
	// earlier message of its batch failed. Leave it false unless the
	// Handler's writes don't depend on order (spec/sink.md, D-18).
	Unordered bool
}

// Sink is a sink's consume loop. Build it with New or NewFunc and hand its
// Run, Resume and Skip to runtime.Hooks. It keeps what it holds across a
// park, since the harness calls Run again after a resume, so a connector
// uses one Sink for the life of the process.
type Sink struct {
	cfg  Config
	spec jsresource.ConsumerSpec // cfg.Consumer, with the MaxDeliver the Sink creates
	tune tuning

	// load, for a Sink from NewFunc, supplies cfg on the first Run that
	// succeeds in calling it; loaded records that it has. Run's.
	load   func(*runtime.Runtime) (Config, error)
	loaded bool

	// wrap, when set, wraps the durable's handle. Tests use it to inject
	// failures.
	wrap func(jetstream.Consumer) jetstream.Consumer

	// running guards against two Runs at once.
	running atomic.Bool

	// The rest is Run's, except where a field says otherwise. A park's
	// shutdown watch (watch) also uses it, but never while Run runs.
	nc    *nats.Conn
	batch []*entry // the batch held, in stream order
	carry []*entry // received beyond the batch's byte limit; the next batch starts with them
	sub   *nats.Subscription
	recv  uint64 // core NATS: the receive counter
	watch *shutdownWatch

	// subErr is the connection's last error when the subscription was
	// made, to tell a denial of it from an older error (core NATS).
	subErr error

	// From the durable's config: the most messages a batch holds (MaxCount,
	// clamped to MaxAckPending), and its MaxRequestBatch and
	// MaxRequestExpires, 0 when unset.
	count    int
	maxBatch int
	maxWait  time.Duration

	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	// trackMu guards tracked, the messages kept from redelivery with
	// InProgress.
	trackMu sync.Mutex
	tracked map[*entry]struct{}

	// mu guards what the hooks and the background goroutines share with Run.
	mu        sync.Mutex
	pub       *status.Publisher  // rt.Status; Run's to set
	cons      jetstream.Consumer // nil until the durable is set up, and after it is gone
	keepEvery time.Duration      // the InProgress interval
	keepKick  chan struct{}      // wakes keepalive when keepEvery shrinks
	parked    parkState          // the park Run last returned
	skip      uint64             // the message Skip asked Run to terminate
	skipping  bool
}

// parkState is the park Run last returned.
type parkState struct {
	active bool
	reason string
	seq    uint64
	hasSeq bool
}

// New checks cfg and returns a Sink for it.
func New(cfg Config) (*Sink, error) {
	s := newSink()
	if err := s.configure(cfg); err != nil {
		return nil, err
	}
	s.loaded = true
	return s, nil
}

// NewFunc returns a Sink whose Config load supplies on the first Run, once
// runtime.Main has loaded the connector's config document. load gets that
// Run's Runtime, the same one every later Run, Resume and Skip is handed, so
// the Handler it returns may keep rt.Status or rt.Conn. Until then the
// Sink is not parked: Resume does nothing and Skip is an error. If load
// fails, or returns a Config New would refuse, Run logs why and parks with
// "config-invalid", and the Run after a resume calls load again. Once a
// Config is accepted, load is not called again: the Sink keeps that Config
// for the life of the process.
func NewFunc(load func(rt *runtime.Runtime) (Config, error)) *Sink {
	s := newSink()
	s.load = load
	return s
}

func newSink() *Sink {
	return &Sink{tune: defaultTuning(), tracked: make(map[*entry]struct{}), keepKick: make(chan struct{}, 1)}
}

// configure checks cfg and makes it the Sink's.
func (s *Sink) configure(cfg Config) error {
	if err := cfg.check(); err != nil {
		return err
	}
	if cfg.RetryBudget == 0 {
		cfg.RetryBudget = DefaultRetryBudget
	}
	s.spec = cfg.Consumer
	if s.spec.Create.MaxDeliver == 0 {
		s.spec.Create.MaxDeliver = -1
	}
	s.cfg = cfg
	return nil
}

// loadConfig calls load, for a Sink from NewFunc that has no Config yet,
// and parks with "config-invalid" if that fails.
func (s *Sink) loadConfig(rt *runtime.Runtime) error {
	if s.loaded {
		return nil
	}
	if s.load == nil {
		return errors.New("sink: a Sink must be built with New or NewFunc")
	}
	cfg, err := s.load(rt)
	if err == nil {
		err = s.configure(cfg)
	}
	if err != nil {
		log.Printf("sink: config: %v", err)
		return s.park(reasonConfigInvalid, 0, false)
	}
	s.loaded = true
	return nil
}

func (c Config) check() error {
	if c.Handler == nil {
		return errors.New("sink: Config.Handler is required")
	}
	js := c.Consumer.Stream != "" || c.Consumer.Durable != ""
	switch {
	case js && c.Subject != "":
		return errors.New("sink: set Config.Consumer or Config.Subject, not both")
	case !js && c.Subject == "":
		return errors.New("sink: set Config.Consumer for a durable or Config.Subject for core NATS")
	case js:
		if !subject.ValidStreamName(c.Consumer.Stream) {
			return fmt.Errorf("sink: stream name %q is not valid (spec/subjects.md)", c.Consumer.Stream)
		}
		if !subject.ValidConsumerName(c.Consumer.Durable) {
			return fmt.Errorf("sink: durable name %q is not valid (spec/subjects.md)", c.Consumer.Durable)
		}
		if c.Consumer.Create.MaxDeliver > 0 {
			return errors.New("sink: Config.Consumer.Create.MaxDeliver must be 0 or -1: " +
				"a sink holds and retries in process, and a durable with a finite MaxDeliver can drop " +
				"a held message (spec/sink.md)")
		}
		if c.Consumer.Create.HeadersOnly {
			return errors.New("sink: Config.Consumer.Create.HeadersOnly is set; a sink needs payloads")
		}
		if c.Queue != "" {
			return errors.New("sink: Config.Queue is for core NATS; a durable is shared by its name")
		}
	default:
		if !subject.ValidPattern(c.Subject) {
			return fmt.Errorf("sink: subject %q is not a valid subject or pattern (spec/subjects.md)", c.Subject)
		}
		if strings.ContainsAny(c.Queue, " \t\r\n") {
			return fmt.Errorf("sink: queue group %q contains white space", c.Queue)
		}
	}
	switch {
	case c.MaxCount < 1:
		return errors.New("sink: Config.MaxCount must be at least 1")
	case c.MaxBytes < 0:
		return errors.New("sink: Config.MaxBytes is negative")
	case c.MaxAge < 0:
		return errors.New("sink: Config.MaxAge is negative")
	case c.RetryBudget < 0:
		return errors.New("sink: Config.RetryBudget is negative")
	}
	return nil
}

// core reports whether the Sink reads core NATS rather than a durable.
func (s *Sink) core() bool { return s.cfg.Subject != "" }

// Run is the sink's main loop, a runtime.Hooks.Run. It returns a
// runtime.Park to park and is called again after a resume or skip, with
// what it held still held. It returns nil once ctx is done, after the drain.
func (s *Sink) Run(ctx context.Context, rt *runtime.Runtime) (err error) {
	if rt == nil || rt.Conn == nil {
		return errors.New("sink: Run needs the Runtime the harness hands it, with its NATS connection")
	}
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("sink: Run is already running")
	}
	defer s.running.Store(false)

	// Back from a park: the watch that would stop the background work at
	// the end of ctx is no longer needed.
	s.unwatch()

	s.mu.Lock()
	s.parked = parkState{}
	s.pub = rt.Status
	s.mu.Unlock()
	s.nc = rt.Conn

	defer func() {
		if ctx.Err() != nil {
			// Draining: what the loop didn't ack is left for the server to
			// redeliver.
			s.shutdown()
			err = nil
			return
		}
		// Parked: keep sending InProgress for what is held, and keep
		// reporting status, until Run is called again or ctx ends.
		s.watchShutdown(ctx)
	}()

	for _, c := range counters {
		s.pub.Add(c, 0)
	}
	if err := s.loadConfig(rt); err != nil {
		return err
	}
	if err := s.setup(ctx); err != nil {
		return err
	}
	s.startBackground()

	// A skip Skip recorded is kept until it is applied, even across a park
	// in setup.
	s.mu.Lock()
	skip, skipping := s.skip, s.skipping
	s.skip, s.skipping = 0, false
	s.mu.Unlock()
	if skipping {
		s.applySkip(skip)
	}

	write, settle, stop := s.workContexts(ctx, rt)
	defer stop()
	return s.loop(ctx, write, settle)
}

// Resume is the runtime.Hooks.Resume: the harness calls Run again once it
// returns. Run then acks the held messages already written, retries the
// rest in stream order with a fresh retry budget, and pulls again. Resume
// itself does nothing, since the work is Run's.
func (s *Sink) Resume(context.Context, *runtime.Runtime) error { return nil }

// Skip is the runtime.Hooks.Skip. key must be the seq= of the reason the
// Sink parked with, in decimal; any other key, or a park whose reason names
// no message, is an error, and the Sink stays parked. Skip only records the
// key: Run, called again, terminates that message (drops it, on core NATS)
// and then carries on as after a resume.
func (s *Sink) Skip(_ context.Context, _ *runtime.Runtime, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case !s.parked.active:
		return errors.New("sink: not parked on a message")
	case !s.parked.hasSeq:
		return fmt.Errorf("sink: the park reason %q names no message to skip", s.parked.reason)
	case key != strconv.FormatUint(s.parked.seq, 10):
		return fmt.Errorf("sink: skip key %q is not the parked message's seq=%d", key, s.parked.seq)
	}
	s.skip, s.skipping = s.parked.seq, true
	return nil
}

// setup creates or validates the durable, or subscribes on core NATS, if
// that isn't done already.
func (s *Sink) setup(ctx context.Context) error {
	if s.core() {
		return s.subscribe()
	}
	return s.ensureDurable(ctx)
}

// park records reason and returns the runtime.Park for it.
func (s *Sink) park(reason string, seq uint64, hasSeq bool) error {
	s.mu.Lock()
	s.parked = parkState{active: true, reason: reason, seq: seq, hasSeq: hasSeq}
	s.mu.Unlock()
	s.pub.Add(counterParked, 1)
	return runtime.Park(reason)
}

// parkOn parks on the message seq: "<code> seq=<n>" (D-19).
func (s *Sink) parkOn(code string, seq uint64) error {
	return s.park(code+" seq="+strconv.FormatUint(seq, 10), seq, true)
}

// shutdownWatch stops the background work when Run's ctx ends while the
// Sink is parked.
type shutdownWatch struct {
	stop func() bool
	done chan struct{}
}

// watchShutdown arms the watch for a park Run is returning.
func (s *Sink) watchShutdown(ctx context.Context) {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		s.shutdown()
	})
	s.watch = &shutdownWatch{stop: stop, done: done}
}

// unwatch disarms the watch, waiting for it if it has already fired.
func (s *Sink) unwatch() {
	w := s.watch
	if w == nil {
		return
	}
	s.watch = nil
	if !w.stop() {
		<-w.done
	}
}

// shutdown stops the background work and lets go of everything held, for
// the server to redeliver.
func (s *Sink) shutdown() {
	s.stopBackground()
	s.release()
	if s.sub != nil {
		_ = s.sub.Unsubscribe()
		s.sub = nil
	}
}

// startBackground starts the goroutines that run beside Run and outlive it
// while the Sink is parked: InProgress for what is held, and status.
func (s *Sink) startBackground() {
	if s.bgCancel != nil || s.core() {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.bgCancel = cancel
	s.bgWG.Go(func() { s.keepalive(ctx) })
	s.bgWG.Go(func() { s.reportPending(ctx) })
}

// stopBackground stops them and waits for them.
func (s *Sink) stopBackground() {
	if s.bgCancel == nil {
		return
	}
	s.bgCancel()
	s.bgWG.Wait()
	s.bgCancel = nil
}

// workContexts returns the contexts the Handler (write) and the acks
// (settle) run under. Neither is cancelled with ctx, so a write in flight
// when the drain begins can finish and be acked. settle is cancelled at the
// drain deadline (rt.ShutdownContext), and write ackReserve before it, so
// what a write that ends with its ctx wrote still has that long to be
// acked. Both are cancelled when the returned func is called.
func (s *Sink) workContexts(ctx context.Context, rt *runtime.Runtime) (write, settle context.Context, stop func()) {
	settle, cancelSettle := context.WithCancel(context.WithoutCancel(ctx))
	write, cancelWrite := context.WithCancel(settle)
	stopWatch := context.AfterFunc(ctx, func() {
		deadline, cancelDeadline := s.drainDeadline(ctx, rt)
		defer cancelDeadline()
		at, _ := deadline.Deadline()
		cutWrite := time.NewTimer(time.Until(at.Add(-s.tune.ackReserve)))
		defer cutWrite.Stop()
		select {
		case <-cutWrite.C:
			cancelWrite()
		case <-settle.Done():
			return
		}
		select {
		case <-deadline.Done():
			cancelSettle()
		case <-settle.Done():
		}
	})
	return write, settle, func() {
		stopWatch()
		cancelSettle()
	}
}

// drainDeadline is rt.ShutdownContext, or, when a test set
// tuning.drainDeadline, a context that ends that long from now.
func (s *Sink) drainDeadline(ctx context.Context, rt *runtime.Runtime) (context.Context, context.CancelFunc) {
	if s.tune.drainDeadline > 0 {
		return context.WithTimeout(context.WithoutCancel(ctx), s.tune.drainDeadline)
	}
	return rt.ShutdownContext(ctx)
}

// tuning holds the Sink's timings. Tests shorten them.
type tuning struct {
	retryBase      time.Duration // the first retry's backoff
	retryMax       time.Duration // the longest retry backoff
	pullRetryMax   time.Duration // the longest backoff after a failed pull or ack
	ackTimeout     time.Duration // how long one ack waits for the server
	ackFailWindow  time.Duration // how long acks fail before the Sink parks
	goneAfter      time.Duration // how long no-responders lasts before consumer info is read
	statusInterval time.Duration // how often consumer info is read for status
	idleWait       time.Duration // the longest pull for a batch's first message
	requestTimeout time.Duration // a consumer info request
	ackReserve     time.Duration // how long before the drain deadline the Handler's ctx ends, for the acks
	drainDeadline  time.Duration // tests: the drain deadline, from the drain's start, in place of rt's
}

func defaultTuning() tuning {
	return tuning{
		retryBase:      200 * time.Millisecond,
		retryMax:       30 * time.Second,
		pullRetryMax:   5 * time.Second,
		ackTimeout:     5 * time.Second,
		ackFailWindow:  time.Minute,
		goneAfter:      5 * time.Second,
		statusInterval: 10 * time.Second,
		idleWait:       5 * time.Second,
		requestTimeout: 5 * time.Second,
		ackReserve:     time.Second,
	}
}

// backoff is a delay that doubles from base up to limit.
type backoff struct {
	base, limit time.Duration
	n           int
}

// next returns the next delay.
func (b *backoff) next() time.Duration {
	d := b.base
	for range b.n {
		if d >= b.limit/2 {
			return b.limit
		}
		d *= 2
	}
	b.n++
	return min(d, b.limit)
}

func (b *backoff) reset() { b.n = 0 }

// sleep waits d, or until ctx is done, and reports whether it waited d.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
