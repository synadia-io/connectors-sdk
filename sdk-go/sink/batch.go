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

package sink

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ackConcurrency is how many acks are in flight at once.
const ackConcurrency = 16

// minPullWait is the shortest wait worth a pull. A batch with less of its
// age left is cut.
const minPullWait = 5 * time.Millisecond

// entryState is where a held message stands.
type entryState uint8

const (
	statePending entryState = iota // not written yet
	stateDone                      // written or filtered, not yet acked
	stateSkip                      // skipped, not yet terminated
	stateSettled                   // acked or terminated: no longer held
)

// entry is a message the Sink holds.
type entry struct {
	msg Message
	js  jetstream.Msg // nil on core NATS

	state  entryState
	tried  bool   // handed to the Handler before
	failed bool   // its last Outcome was Retry or Poison
	code   string // that Outcome's code, checked
}

// loop writes batch after batch until it parks or ctx is done. write is
// the Handler's context and settle the acks' (workContexts).
func (s *Sink) loop(ctx, write, settle context.Context) error {
	for {
		if len(s.batch) == 0 {
			if err := s.fill(ctx); err != nil {
				return err
			}
			if ctx.Err() != nil {
				return nil
			}
		}
		if err := s.process(ctx, write, settle); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// filler cuts a batch from the messages as they arrive.
type filler struct {
	maxCount, maxBytes int
	maxAge             time.Duration

	batch    []*entry
	carry    []*entry
	bytes    int
	deadline time.Time // MaxAge after the batch's first message
	full     bool
	polled   bool // MaxAge 0: the one pull for what is available is done
}

// add takes e into the batch, or into the carry once the batch is full. A
// message that would take the batch past MaxBytes ends it, unless it is
// the batch's first, and so does one that arrives after the batch's age has
// passed, as one can that the server sent just before a pull's expiry.
func (f *filler) add(e *entry) {
	size := len(e.msg.Data)
	late := f.maxAge > 0 && len(f.batch) > 0 && time.Now().After(f.deadline)
	if f.full || late || (len(f.batch) > 0 && f.maxBytes > 0 && f.bytes+size > f.maxBytes) {
		f.full = true
		f.carry = append(f.carry, e)
		return
	}
	if len(f.batch) == 0 {
		f.deadline = time.Now().Add(f.maxAge)
	}
	f.batch = append(f.batch, e)
	f.bytes += size
	if len(f.batch) >= f.maxCount || (f.maxBytes > 0 && f.bytes >= f.maxBytes) {
		f.full = true
	}
}

// next returns how many messages the next pull asks for and how long it
// waits, or ok false when the batch is to be cut as it is. A pull for a
// batch's first message waits up to idle; later pulls ask for no more than
// the batch has room for and wait no longer than its age has left. A pull
// never asks for more than maxBatch nor waits longer than maxWait, the
// durable's MaxRequestBatch and MaxRequestExpires, when they are set.
func (f *filler) next(idle time.Duration, maxBatch int, maxWait time.Duration) (n int, wait time.Duration, ok bool) {
	if len(f.batch) == 0 {
		n, wait = 1, idle
	} else {
		n = f.maxCount - len(f.batch)
		if f.maxBytes > 0 {
			// Ask for about as many as fit, so the pull doesn't wait for
			// messages the batch has no room for.
			n = min(n, max(1, (f.maxBytes-f.bytes)/max(1, f.bytes/len(f.batch))))
		}
		if f.maxAge == 0 {
			if f.polled {
				return 0, 0, false
			}
			f.polled = true
			return capPull(n, 0, maxBatch, maxWait)
		}
		wait = time.Until(f.deadline)
		if wait < minPullWait {
			return 0, 0, false
		}
	}
	return capPull(n, wait, maxBatch, maxWait)
}

func capPull(n int, wait time.Duration, maxBatch int, maxWait time.Duration) (int, time.Duration, bool) {
	if maxBatch > 0 {
		n = min(n, maxBatch)
	}
	if maxWait > 0 {
		wait = min(wait, maxWait)
	}
	return n, wait, true
}

// fill reads the next batch into s.batch, starting with the messages
// carried over from the last one. It returns when the batch is cut, when
// ctx is done (the batch, never written, is then let go by the drain), or
// with a park.
func (s *Sink) fill(ctx context.Context) error {
	// An age too short to wait out takes what is available, as 0 does.
	maxAge := s.cfg.MaxAge
	if maxAge <= minPullWait {
		maxAge = 0
	}
	f := &filler{maxCount: s.maxCount(), maxBytes: s.cfg.MaxBytes, maxAge: maxAge}
	carried := s.carry
	s.carry = nil
	for _, e := range carried {
		f.add(e)
	}
	defer func() { s.batch, s.carry = f.batch, f.carry }()

	var p pullState
	for !f.full && ctx.Err() == nil {
		maxBatch, maxWait := s.pullLimits()
		n, wait, ok := f.next(s.tune.idleWait, maxBatch, maxWait)
		if !ok {
			break
		}
		err := s.pull(ctx, n, wait, f.add)
		if err == nil {
			p.reset()
			continue
		}
		if ctx.Err() != nil {
			return nil
		}
		if park, letGo := s.pullFailed(ctx, err, &p); park != nil {
			if letGo {
				// The batch and carry are let go with the durable.
				f.batch, f.carry = nil, nil
			}
			return park
		}
	}
	return nil
}

// pullState follows the failures of successive pulls.
type pullState struct {
	backoff        backoff
	noRespondSince time.Time // when no-responders began, if it is going on
}

func (p *pullState) reset() {
	p.backoff.reset()
	p.noRespondSince = time.Time{}
}

// pull reads up to n messages, waiting up to wait (or taking only what is
// available, for 0), and hands each to add as it arrives.
func (s *Sink) pull(ctx context.Context, n int, wait time.Duration, add func(*entry)) error {
	if s.core() {
		return s.pullCore(ctx, n, wait, add)
	}
	return s.pullDurable(ctx, n, wait, add)
}

// process writes the held batch until every message of it is acked or
// terminated, retrying what fails. It returns with a park, or nil once the
// batch is done or ctx is done.
//
// The retry budget bounds a batch that makes no progress: an attempt that
// writes at least one held message restarts it, and the backoff with it.
func (s *Sink) process(ctx, write, settle context.Context) error {
	var (
		retries     = backoff{base: s.tune.retryBase, limit: s.tune.retryMax}
		budgetStart time.Time // when the last attempt that wrote something, or else the first failed one, began
		nextTry     time.Time // when the next attempt is due

		acks       = backoff{base: s.tune.retryBase, limit: s.tune.pullRetryMax}
		ackFailing time.Time // when acks began to fail, if they still do
		ackNoResp  time.Time // when acks began to get no responders, if they still do
		nextAck    time.Time
	)
	for {
		ackErr := s.ackRound(settle)
		now := time.Now()
		if ackErr == nil {
			acks.reset()
			ackFailing, ackNoResp = time.Time{}, time.Time{}
		} else {
			if !s.nc.IsConnected() {
				// NATS itself is away. The acks go out once it is back, as
				// pulls do, so the outage doesn't count toward the window.
				ackFailing, ackNoResp = time.Time{}, time.Time{}
			} else {
				if ackFailing.IsZero() {
					ackFailing = now
				}
				if !errors.Is(ackErr, nats.ErrNoResponders) {
					ackNoResp = time.Time{}
				} else if ackNoResp.IsZero() {
					ackNoResp = now
				}
			}
			switch {
			case ctx.Err() != nil, ackFailing.IsZero():
			case !ackNoResp.IsZero() && now.Sub(ackNoResp) >= s.tune.goneAfter && s.consumerGone(ctx):
				return s.goneDurable()
			case now.Sub(ackFailing) >= s.tune.ackFailWindow:
				log.Printf("sink: acks have failed for %s: parking", s.tune.ackFailWindow)
				return s.park(reasonAckFailed, 0, false)
			}
			nextAck = now.Add(acks.next())
		}

		pending := s.pending()
		if len(pending) == 0 && ackErr == nil {
			s.batch = nil
			return nil
		}
		if ctx.Err() != nil {
			// Draining: no new write or retry.
			return nil
		}

		if len(pending) > 0 && !now.Before(nextTry) {
			outcomes := s.call(write, pending)
			poison, wrote := s.apply(pending, outcomes)
			if ctx.Err() != nil {
				continue // ack what was written, then stop
			}
			if poison != nil {
				_ = s.ackRound(settle)
				return s.parkOn(poison.code, poison.msg.Seq)
			}
			if first := firstFailed(pending); first != nil {
				if budgetStart.IsZero() || wrote > 0 {
					budgetStart = now
				}
				if wrote > 0 {
					retries.reset()
				}
				left := s.cfg.RetryBudget - time.Since(budgetStart)
				if left <= 0 {
					_ = s.ackRound(settle)
					return s.parkOn(codeBudgetSpent+"/"+first.code, first.msg.Seq)
				}
				nextTry = time.Now().Add(min(retries.next(), left))
			}
			continue
		}

		wake := nextTry
		if ackErr != nil && (len(pending) == 0 || nextAck.Before(wake)) {
			wake = nextAck
		}
		sleep(ctx, time.Until(wake))
	}
}

// pending returns the held messages not yet written, in stream order.
func (s *Sink) pending() []*entry {
	var out []*entry
	for _, e := range s.batch {
		if e.state == statePending {
			out = append(out, e)
		}
	}
	return out
}

// firstFailed returns the first of es, in stream order, whose last Outcome
// was a failure.
func firstFailed(es []*entry) *entry {
	for _, e := range es {
		if e.state == statePending && e.failed {
			return e
		}
	}
	return nil
}

// call hands pending to the Handler. A panic becomes a Poison outcome for
// every message, so the Sink parks on the first.
func (s *Sink) call(ctx context.Context, pending []*entry) (outcomes []Outcome) {
	msgs := make([]Message, len(pending))
	var retried int64
	for i, e := range pending {
		msgs[i] = e.msg
		if e.tried {
			retried++
		}
		e.tried = true
	}
	s.pub.Add(counterRetried, retried)
	defer func() {
		if r := recover(); r != nil {
			log.Printf("sink: the handler panicked: %v\n%s", r, debug.Stack())
			outcomes = make([]Outcome, len(pending))
			for i := range outcomes {
				outcomes[i] = Poison(codeHandlerPanic)
			}
		}
	}()
	return s.cfg.Handler(ctx, msgs)
}

// apply records the Handler's outcomes for pending and returns the first
// poison message, if any, and how many messages are now done. Unless the
// Sink is Unordered, a message after the first that failed stays pending
// whatever its Outcome (D-18): it is written again with the rest.
func (s *Sink) apply(pending []*entry, outcomes []Outcome) (poison *entry, done int) {
	if len(outcomes) != len(pending) {
		log.Printf("sink: the handler returned %d outcomes for %d messages", len(outcomes), len(pending))
	}
	var written, filtered int64
	blocked := false // an earlier message of the batch failed
	for i, e := range pending {
		var o Outcome
		if i < len(outcomes) {
			o = outcomes[i]
		}
		e.failed = false
		switch o.kind {
		case kindWritten, kindFiltered:
			if blocked {
				continue
			}
			e.state = stateDone
			if o.kind == kindWritten {
				written++
			} else {
				filtered++
			}
			continue
		case kindRetry:
			e.code = checkCode(o.code, codeWriteFailed)
		case kindPoison:
			e.code = checkCode(o.code, codeWriteRejected)
		default:
			e.code = codeNoOutcome
		}
		e.failed = true
		blocked = !s.cfg.Unordered
		if o.kind != kindRetry && poison == nil {
			poison = e
		}
	}
	s.pub.Add(counterWritten, written)
	s.pub.Add(counterFiltered, filtered)
	if s.core() {
		s.batch = slices.DeleteFunc(s.batch, func(e *entry) bool { return e.state == stateDone })
	}
	return poison, int(written + filtered)
}

// checkCode returns code if it is valid (D-19), else fallback.
func checkCode(code, fallback string) string {
	if validCode(code) {
		return code
	}
	log.Printf("sink: the handler gave the outcome code %q, which is not lowercase letters, digits and '-' "+
		"joined by '/'; using %q", code, fallback)
	return fallback
}

// applySkip carries out the skip Skip recorded: the message is terminated
// with the next acks, and counted as skipped once the server confirms it,
// or, on core NATS, dropped.
func (s *Sink) applySkip(seq uint64) {
	for _, e := range s.batch {
		if e.msg.Seq != seq || e.state != statePending {
			continue
		}
		log.Printf("sink: skipping the message at seq=%d", seq)
		if s.core() {
			s.batch = slices.DeleteFunc(s.batch, func(x *entry) bool { return x == e })
			s.pub.Add(counterSkipped, 1)
		} else {
			e.state = stateSkip
		}
		return
	}
	log.Printf("sink: the message at seq=%d to skip is no longer held", seq)
}

// ackRound acks the held messages written or filtered and terminates the
// one skipped, ackConcurrency at a time, each on its own context. What the
// server confirmed is no longer held. It returns the first failure.
func (s *Sink) ackRound(settle context.Context) error {
	var todo []*entry
	for _, e := range s.batch {
		if e.state == stateDone || e.state == stateSkip {
			todo = append(todo, e)
		}
	}
	if len(todo) == 0 || s.core() {
		return nil
	}

	errs := make([]error, len(todo))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(ackConcurrency, len(todo)) {
		wg.Go(func() {
			for i := range jobs {
				errs[i] = s.settle(settle, todo[i])
			}
		})
	}
	for i := range todo {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	var first error
	failed := 0
	for i, e := range todo {
		if errs[i] != nil {
			failed++
			if first == nil {
				first = errs[i]
			}
			continue
		}
		if e.state == stateSkip {
			s.pub.Add(counterSkipped, 1)
		}
		e.state = stateSettled
		s.untrack(e)
	}
	s.batch = slices.DeleteFunc(s.batch, func(e *entry) bool { return e.state == stateSettled })
	if failed == 0 {
		return nil
	}
	s.pub.Add(counterAckErrors, int64(failed))
	log.Printf("sink: %d of %d acks unconfirmed: %v; retrying", failed, len(todo), first)
	return fmt.Errorf("sink: %d acks unconfirmed: %w", failed, first)
}

// settle acks e, or terminates it if it was skipped, and waits for the
// server to confirm.
func (s *Sink) settle(settle context.Context, e *entry) error {
	ctx, cancel := context.WithTimeout(settle, s.tune.ackTimeout)
	defer cancel()
	if e.state == stateSkip {
		// Msg.Term doesn't wait for the server; the request does.
		_, err := s.nc.RequestWithContext(ctx, e.js.Reply(), []byte("+TERM"))
		return err
	}
	err := e.js.DoubleAck(ctx)
	if errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
		return nil
	}
	return err
}

// track keeps e from redelivery with InProgress until it is acked,
// terminated or let go.
func (s *Sink) track(e *entry) {
	s.trackMu.Lock()
	s.tracked[e] = struct{}{}
	s.trackMu.Unlock()
}

func (s *Sink) untrack(e *entry) {
	s.trackMu.Lock()
	delete(s.tracked, e)
	s.trackMu.Unlock()
}

// release lets go of everything held, for the server to redeliver.
func (s *Sink) release() {
	s.trackMu.Lock()
	clear(s.tracked)
	s.trackMu.Unlock()
	s.batch, s.carry = nil, nil
}
