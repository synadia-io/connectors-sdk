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
	"errors"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/synadia-io/connectors-sdk/sdk-go/identity"
	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
	"github.com/synadia-io/connectors-sdk/sdk-go/status"
)

// TestMain fails the suite if a test leaves a goroutine running: the
// Sink's keepalive and status goroutines, its ack workers, a pull, or a
// server or client a test forgot to shut down.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// waitTimeout bounds every wait. It is generous: the tests assert what
// happens, not how fast.
const waitTimeout = 10 * time.Second

const (
	testStream  = "S"
	testDurable = "D"
)

// env is an embedded JetStream server, the connection the Sink runs on,
// and a second connection the test publishes and inspects with.
type env struct {
	t   *testing.T
	nc  *nats.Conn
	obs *nats.Conn
	js  jetstream.JetStream
	rt  *runtime.Runtime
}

func newEnv(t *testing.T) *env {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	return envOn(t, startServer(t, &opts).ClientURL())
}

// startServer starts a server from opts, shut down at the end of the test.
func startServer(t *testing.T, opts *server.Options) *server.Server {
	t.Helper()
	srv := natstest.RunServer(opts)
	if srv == nil {
		t.Fatal("nats-server: failed to start in-process test server")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv
}

// envOn is an env on the server at url.
func envOn(t *testing.T, url string, opts ...nats.Option) *env {
	t.Helper()
	return envAs(t, url, opts, opts)
}

// envAs is an env on the server at url, the Sink connecting with sinkOpts
// and the test with testOpts.
func envAs(t *testing.T, url string, sinkOpts, testOpts []nats.Option) *env {
	t.Helper()
	connect := func(opts []nats.Option) *nats.Conn {
		opts = append(slices.Clone(opts), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
		nc, err := nats.Connect(url, opts...)
		if err != nil {
			t.Fatalf("nats.Connect: %v", err)
		}
		t.Cleanup(nc.Close)
		return nc
	}
	nc, obs := connect(sinkOpts), connect(testOpts)
	js, err := jetstream.New(obs)
	if err != nil {
		t.Fatal(err)
	}
	id := identity.Identity{Namespace: "test", ConnectorID: "sink-1", InstanceID: "sink-1"}
	return &env{
		t: t, nc: nc, obs: obs, js: js,
		rt: &runtime.Runtime{ID: id, Conn: nc, Status: status.NewPublisher(nc, id)},
	}
}

// envDenied is an env whose Sink connects as a user that may publish and
// subscribe to anything except deny, a JetStream server, and whose test
// connects as one that may do anything.
func envDenied(t *testing.T, deny server.Permissions) *env {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	perms := &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: []string{">"}},
		Subscribe: &server.SubjectPermission{Allow: []string{">"}},
	}
	if deny.Publish != nil {
		perms.Publish.Deny = deny.Publish.Deny
	}
	if deny.Subscribe != nil {
		perms.Subscribe.Deny = deny.Subscribe.Deny
	}
	opts.Users = []*server.User{
		{Username: "admin", Password: "admin"},
		{Username: "sink", Password: "sink", Permissions: perms},
	}
	srv := startServer(t, &opts)
	return envAs(t, srv.ClientURL(),
		[]nats.Option{nats.UserInfo("sink", "sink")}, []nats.Option{nats.UserInfo("admin", "admin")})
}

// stream creates the test stream, capturing "s.>".
func (e *env) stream() {
	e.t.Helper()
	if _, err := e.js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: testStream, Subjects: []string{"s.>"},
	}); err != nil {
		e.t.Fatalf("CreateStream: %v", err)
	}
}

// durable creates the durable as an operator would, from cfg.
func (e *env) durable(cfg jetstream.ConsumerConfig) {
	e.t.Helper()
	cfg.Durable = testDurable
	if _, err := e.js.CreateConsumer(context.Background(), testStream, cfg); err != nil {
		e.t.Fatalf("CreateConsumer: %v", err)
	}
}

// publish publishes each payload to "s.x" through JetStream.
func (e *env) publish(payloads ...string) {
	e.t.Helper()
	for _, p := range payloads {
		if _, err := e.js.Publish(context.Background(), "s.x", []byte(p)); err != nil {
			e.t.Fatalf("Publish: %v", err)
		}
	}
}

// info reads the durable's consumer info.
func (e *env) info() *jetstream.ConsumerInfo {
	e.t.Helper()
	info, err := e.tryInfo()
	if err != nil {
		e.t.Fatalf("consumer info: %v", err)
	}
	return info
}

func (e *env) tryInfo() (*jetstream.ConsumerInfo, error) {
	c, err := e.js.Consumer(context.Background(), testStream, testDurable)
	if err != nil {
		return nil, err
	}
	return c.Info(context.Background())
}

// waitInfo waits until the durable exists and its consumer info satisfies
// cond.
func (e *env) waitInfo(what string, cond func(*jetstream.ConsumerInfo) bool) *jetstream.ConsumerInfo {
	e.t.Helper()
	var last *jetstream.ConsumerInfo
	waitFor(e.t, what, func() bool {
		info, err := e.tryInfo()
		if err != nil {
			return false
		}
		last = info
		return cond(info)
	})
	return last
}

// spec is the ConsumerSpec of the test durable.
func spec(create jetstream.ConsumerConfig) jsresource.ConsumerSpec {
	return jsresource.ConsumerSpec{Stream: testStream, Durable: testDurable, Create: create}
}

// testTuning keeps the tests quick without changing what they test.
var testTuning = sink.Tuning{
	RetryBase:     20 * time.Millisecond,
	AckTimeout:    time.Second,
	AckFailWindow: time.Minute,
	GoneAfter:     300 * time.Millisecond,
}

// newSink builds a Sink with the test tuning, and t applied over it.
func newSink(tb testing.TB, cfg sink.Config, t ...sink.Tuning) *sink.Sink {
	tb.Helper()
	s, err := sink.New(cfg)
	if err != nil {
		tb.Fatalf("sink.New: %v", err)
	}
	sink.Tune(s, testTuning)
	for _, t := range t {
		sink.Tune(s, t)
	}
	return s
}

// runner runs a Sink the way the harness does: Run, and Run again after a
// resume or skip, with the same ctx.
type runner struct {
	t      *testing.T
	s      *sink.Sink
	rt     *runtime.Runtime
	ctx    context.Context
	cancel context.CancelFunc
	done   chan error
}

func (e *env) run(s *sink.Sink) *runner {
	ctx, cancel := context.WithCancel(context.Background())
	r := &runner{t: e.t, s: s, rt: e.rt, ctx: ctx, cancel: cancel}
	e.t.Cleanup(func() {
		cancel()
		if r.done != nil {
			select {
			case <-r.done:
			case <-time.After(waitTimeout):
				e.t.Error("Run did not return after its ctx was cancelled")
			}
		}
		sink.Close(s)
	})
	r.start()
	return r
}

func (r *runner) start() {
	done := make(chan error, 1)
	r.done = done
	go func() { done <- r.s.Run(r.ctx, r.rt) }()
}

// result waits for Run to return.
func (r *runner) result() error {
	r.t.Helper()
	select {
	case err := <-r.done:
		r.done = nil
		return err
	case <-time.After(waitTimeout):
		r.t.Fatal("Run did not return")
		return nil
	}
}

// parked waits for Run to park and returns the reason.
func (r *runner) parked() string {
	r.t.Helper()
	return reasonOf(r.t, r.result())
}

// running fails the test if Run has returned.
func (r *runner) running() {
	r.t.Helper()
	select {
	case err := <-r.done:
		r.done = nil
		r.t.Fatalf("Run returned %v, want it still running", err)
	default:
	}
}

// resume does what the harness does on resume: Resume, then Run again.
func (r *runner) resume() {
	r.t.Helper()
	if err := r.s.Resume(r.ctx, r.rt); err != nil {
		r.t.Fatalf("Resume: %v", err)
	}
	r.start()
}

// skip does what the harness does on skip: Skip, then Run again.
func (r *runner) skip(key string) {
	r.t.Helper()
	if err := r.s.Skip(r.ctx, r.rt, key); err != nil {
		r.t.Fatalf("Skip(%q): %v", key, err)
	}
	r.start()
}

// stop cancels Run's ctx, as SIGTERM does, and waits for Run to return.
func (r *runner) stop() error {
	r.t.Helper()
	r.cancel()
	return r.result()
}

// reasonOf returns the reason of the runtime.Park err is.
func reasonOf(t *testing.T, err error) string {
	t.Helper()
	const prefix = "park: "
	if err == nil || !strings.HasPrefix(err.Error(), prefix) {
		t.Fatalf("Run returned %v, want a park", err)
	}
	return strings.TrimPrefix(err.Error(), prefix)
}

// recorder is a Handler that records each call and answers with decide,
// or Written for every message when decide is nil.
type recorder struct {
	mu     sync.Mutex
	calls  [][]sink.Message
	decide func(call int, msgs []sink.Message) []sink.Outcome
}

func (r *recorder) handle(_ context.Context, msgs []sink.Message) []sink.Outcome {
	r.mu.Lock()
	call := len(r.calls)
	r.calls = append(r.calls, slices.Clone(msgs))
	decide := r.decide
	r.mu.Unlock()
	if decide == nil {
		return all(len(msgs), sink.Written())
	}
	return decide(call, msgs)
}

func (r *recorder) setDecide(decide func(call int, msgs []sink.Message) []sink.Outcome) {
	r.mu.Lock()
	r.decide = decide
	r.mu.Unlock()
}

// seqs returns the seqs each call was handed.
func (r *recorder) seqs() [][]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]uint64, len(r.calls))
	for i, c := range r.calls {
		out[i] = seqsOf(c)
	}
	return out
}

// call returns the messages of call i.
func (r *recorder) call(i int) []sink.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[i]
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// waitCalls waits for at least n calls and returns the seqs of each.
func (r *recorder) waitCalls(t *testing.T, n int) [][]uint64 {
	t.Helper()
	waitFor(t, "handler calls", func() bool { return r.count() >= n })
	return r.seqs()
}

func seqsOf(msgs []sink.Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Seq
	}
	return out
}

func all(n int, o sink.Outcome) []sink.Outcome {
	out := make([]sink.Outcome, n)
	for i := range out {
		out[i] = o
	}
	return out
}

// waitFor polls cond until it holds, failing the test on timeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", waitTimeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitSinkGoroutinesGone waits until no goroutine is running the Sink's
// code: its keepalive and status goroutines, its drain watch, its ack
// workers. A drain must stop them all by itself, without Close.
func waitSinkGoroutinesGone(t *testing.T) {
	t.Helper()
	var stacks string
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		buf = buf[:goruntime.Stack(buf, true)]
		var left []string
		for g := range strings.SplitSeq(string(buf), "\n\n") {
			if strings.Contains(g, "sdk-go/sink.") {
				left = append(left, g)
			}
		}
		if len(left) == 0 {
			return
		}
		stacks = strings.Join(left, "\n\n")
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines of the Sink still running after Run returned:\n%s", stacks)
}

// counter returns a status counter.
func counter(rt *runtime.Runtime, name string) int64 {
	return rt.Status.Snapshot().Counters[name]
}

// wrapped is a durable handle that injects failures and counts calls.
type wrapped struct {
	jetstream.Consumer

	mu         sync.Mutex
	fetches    []int   // the n of each pull
	fetchFails []error // what the next pulls fail with, in turn
	ackFailN   int     // how many acks fail next; -1 for all
	infos      atomic.Int32
	progress   atomic.Int64 // InProgress calls
	failProg   atomic.Bool  // InProgress reports a failure, after sending
	failInfo   atomic.Bool  // consumer info fails

	// done ends the goroutines wrapping a pull's messages, at the end of
	// the test: one a drain stopped reading waits for nats.go to end the
	// pull, up to a second past its expiry.
	done chan struct{}
}

func (w *wrapped) nextFetch(n int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fetches = append(w.fetches, n)
	if len(w.fetchFails) == 0 {
		return nil
	}
	err := w.fetchFails[0]
	w.fetchFails = w.fetchFails[1:]
	return err
}

func (w *wrapped) Fetch(n int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if err := w.nextFetch(n); err != nil {
		return failedBatch(err), nil
	}
	b, err := w.Consumer.Fetch(n, opts...)
	if err != nil {
		return nil, err
	}
	return &wrappedBatch{MessageBatch: b, w: w, n: n}, nil
}

func (w *wrapped) FetchNoWait(n int) (jetstream.MessageBatch, error) {
	if err := w.nextFetch(n); err != nil {
		return failedBatch(err), nil
	}
	b, err := w.Consumer.FetchNoWait(n)
	if err != nil {
		return nil, err
	}
	return &wrappedBatch{MessageBatch: b, w: w, n: n}, nil
}

func (w *wrapped) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	w.infos.Add(1)
	if w.failInfo.Load() {
		return nil, context.DeadlineExceeded
	}
	return w.Consumer.Info(ctx)
}

func (w *wrapped) failAcks(n int) {
	w.mu.Lock()
	w.ackFailN = n
	w.mu.Unlock()
}

// ackFails reports whether this ack is to fail.
func (w *wrapped) ackFails() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.ackFailN < 0:
		return true
	case w.ackFailN > 0:
		w.ackFailN--
		return true
	}
	return false
}

func (w *wrapped) failFetches(errs ...error) {
	w.mu.Lock()
	w.fetchFails = append(w.fetchFails, errs...)
	w.mu.Unlock()
}

func (w *wrapped) pulls() []int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.fetches)
}

// wrapWith makes s read through a new wrapped handle and returns it. Call
// it before env.run, so the runner's cleanup comes first.
func wrapWith(t *testing.T, s *sink.Sink) *wrapped {
	w := &wrapped{done: make(chan struct{})}
	t.Cleanup(func() { close(w.done) })
	sink.WrapConsumer(s, func(c jetstream.Consumer) jetstream.Consumer {
		w.Consumer = c
		return w
	})
	return w
}

type wrappedBatch struct {
	jetstream.MessageBatch
	w *wrapped
	n int
}

// Messages wraps each message. Its buffer holds the whole pull, as nats.go's
// does, so a pull a drain stops reading leaves no goroutine blocked.
func (b *wrappedBatch) Messages() <-chan jetstream.Msg {
	out := make(chan jetstream.Msg, b.n)
	in := b.MessageBatch.Messages()
	go func() {
		for {
			select {
			case m, ok := <-in:
				if !ok {
					close(out)
					return
				}
				out <- &wrappedMsg{Msg: m, w: b.w}
			case <-b.w.done:
				return
			}
		}
	}()
	return out
}

type wrappedMsg struct {
	jetstream.Msg
	w *wrapped
}

func (m *wrappedMsg) DoubleAck(ctx context.Context) error {
	if m.w.ackFails() {
		return context.DeadlineExceeded // as an ack lost to a leader move times out
	}
	return m.Msg.DoubleAck(ctx)
}

func (m *wrappedMsg) InProgress() error {
	m.w.progress.Add(1)
	err := m.Msg.InProgress()
	if m.w.failProg.Load() {
		return errors.New("injected InProgress failure")
	}
	return err
}

// failedBatch is a pull the server answered with err.
func failedBatch(err error) jetstream.MessageBatch {
	ch := make(chan jetstream.Msg)
	close(ch)
	return errBatch{ch: ch, err: err}
}

type errBatch struct {
	ch  chan jetstream.Msg
	err error
}

func (b errBatch) Messages() <-chan jetstream.Msg { return b.ch }
func (b errBatch) Error() error                   { return b.err }

// errNoResponders is the error a pull gets while nothing answers for the
// durable: during a leader election, or when it doesn't exist.
var errNoResponders = nats.ErrNoResponders
