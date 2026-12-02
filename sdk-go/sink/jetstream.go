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
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
)

// defaultAckWait is the server's AckWait, for a durable that reports none.
const defaultAckWait = 30 * time.Second

// ensureDurable creates or validates the durable, unless the Sink already
// has it, and reads from its config what the Sink adapts to.
//
// A definitive answer (denied, incompatible, no stream to read and none to
// create) parks at once. Any other failure, such as a timeout or JetStream
// being unavailable during a leader election, is retried with the write
// retries' backoff, and parks "durable-unavailable" only once it has lasted
// RetryBudget. A drain ends the retries at once.
func (s *Sink) ensureDurable(ctx context.Context) error {
	s.mu.Lock()
	have := s.cons != nil
	s.mu.Unlock()
	if have {
		return nil
	}
	js, err := jetstream.New(s.nc)
	if err != nil {
		log.Printf("sink: %v", err)
		return s.park(reasonDurableUnavailable, 0, false)
	}
	var (
		res     jsresource.ConsumerResult
		retries = backoff{base: s.tune.retryBase, limit: s.tune.retryMax}
		since   time.Time
	)
	for {
		res, err = jsresource.EnsureConsumer(ctx, js, s.spec)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err() // draining
		}
		reason := setupReason(err)
		if reason != reasonDurableUnavailable {
			log.Printf("sink: %v", err)
			return s.park(reason, 0, false)
		}
		if since.IsZero() {
			since = time.Now()
		}
		if time.Since(since) >= s.cfg.RetryBudget {
			log.Printf("sink: %v; failing for %s: parking", err, s.cfg.RetryBudget)
			return s.park(reasonDurableUnavailable, 0, false)
		}
		delay := retries.next()
		log.Printf("sink: %v; retrying in %s", err, delay)
		sleep(ctx, delay)
	}
	info := res.Consumer.CachedInfo()
	cfg := info.Config
	switch {
	case cfg.HeadersOnly:
		log.Printf("sink: durable %q on stream %q delivers headers only; a sink needs payloads",
			s.spec.Durable, s.spec.Stream)
		return s.park(reasonDurableIncompatible, 0, false)
	case len(cfg.PriorityGroups) > 0:
		log.Printf("sink: durable %q on stream %q has priority groups, which the sink doesn't pull with",
			s.spec.Durable, s.spec.Stream)
		return s.park(reasonDurableIncompatible, 0, false)
	}
	if res.Created {
		log.Printf("sink: created durable %q on stream %q; it delivers from its start position",
			s.spec.Durable, s.spec.Stream)
	}
	if cfg.MaxDeliver > 0 {
		log.Printf("sink: durable %q has MaxDeliver %d: a message the server has delivered that often is "+
			"not redelivered after a crash or drain (spec/sink.md, the MaxDeliver caveat)",
			s.spec.Durable, cfg.MaxDeliver)
	}

	s.count = s.cfg.MaxCount
	if cfg.MaxAckPending > 0 && s.count > cfg.MaxAckPending {
		log.Printf("sink: batches of at most %d messages, the durable's MaxAckPending, not %d",
			cfg.MaxAckPending, s.count)
		s.count = cfg.MaxAckPending
	}
	s.maxBatch, s.maxWait = cfg.MaxRequestBatch, cfg.MaxRequestExpires

	cons := res.Consumer
	if s.wrap != nil {
		cons = s.wrap(cons)
	}
	s.mu.Lock()
	s.cons = cons
	s.mu.Unlock()
	s.setKeepEvery(keepaliveInterval(cfg))
	s.pub.SetPending(int64(info.NumPending), int64(info.NumAckPending))
	return nil
}

// keepaliveInterval is a third of the tightest ack deadline a held message
// can have: the shorter of AckWait and the smallest BackOff entry (D-18).
func keepaliveInterval(cfg jetstream.ConsumerConfig) time.Duration {
	wait := cfg.AckWait
	for _, b := range cfg.BackOff {
		if b > 0 && (wait <= 0 || b < wait) {
			wait = b
		}
	}
	if wait <= 0 {
		wait = defaultAckWait
	}
	return max(wait/3, time.Millisecond)
}

// maxCount is the most messages a batch holds.
func (s *Sink) maxCount() int {
	if s.core() {
		return s.cfg.MaxCount
	}
	return s.count
}

// pullLimits returns the durable's MaxRequestBatch and MaxRequestExpires,
// 0 when unset.
func (s *Sink) pullLimits() (int, time.Duration) {
	if s.core() {
		return 0, 0
	}
	return s.maxBatch, s.maxWait
}

// pullDurable sends one pull request to the durable, for up to n messages
// waiting up to wait (or for what is available, for 0), and tracks each
// message for InProgress as it arrives.
//
// The pull ends when the server says so: on its count, or at its expiry,
// which is wait. Every message the server sends for the pull arrives before
// that answer, so none is delivered to a pull the Sink has given up on and
// left untracked, to come back after AckWait out of stream order. The
// client's own cutoff trails the server's expiry by a second (FetchMaxWait),
// well over a round trip. Only a drain stops reading a pull early: what it
// still delivers is redelivered, as the drain leaves everything unacked.
func (s *Sink) pullDurable(ctx context.Context, n int, wait time.Duration, add func(*entry)) (err error) {
	// A denied pull request is dropped by the server and reported only to
	// the connection, so the pull itself just ends empty.
	before := s.nc.LastError()
	defer func() {
		if ctx.Err() == nil {
			subj := "Publish to " + strconv.Quote("$JS.API.CONSUMER.MSG.NEXT."+s.spec.Stream+"."+s.spec.Durable)
			if d := denied(s.nc, before, subj, errPullDenied); d != nil {
				err = d
			}
		}
	}()
	var msgs jetstream.MessageBatch
	if wait <= 0 {
		msgs, err = s.cons.FetchNoWait(n)
	} else {
		msgs, err = s.cons.Fetch(n, jetstream.FetchMaxWait(wait))
	}
	if err != nil {
		return err
	}
	ch := msgs.Messages()
	checked := false // consumer info has said the durable sends payloads
	for {
		select {
		case m, ok := <-ch:
			if !ok {
				return msgs.Error()
			}
			if !checked && looksHeadersOnly(m) {
				headersOnly, err := s.deliversHeadersOnly(ctx)
				if err != nil || headersOnly {
					// Hand none of it to the Handler, and give back what
					// this pull brings from here on, so it comes back first,
					// in stream order. Either way the Sink parks: pulling it
					// again would spend a delivery on it each time.
					giveBack(ctx, m, ch)
					if err != nil {
						return fmt.Errorf("%w: %w", errHeadersOnlyUnchecked, err)
					}
					return errHeadersOnly
				}
				checked = true
			}
			e := &entry{js: m, msg: Message{Subject: m.Subject(), Header: m.Headers(), Data: m.Data()}}
			if md, err := m.Metadata(); err == nil {
				e.msg.Seq = md.Sequence.Stream
				e.msg.Stream, e.msg.Domain, e.msg.Timestamp = md.Stream, md.Domain, md.Timestamp
			}
			s.track(e)
			add(e)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// looksHeadersOnly reports whether m came without its payload, as a
// durable that delivers headers only sends it: an empty payload and a
// Nats-Msg-Size header giving its size. A stream can also store such
// messages, republished headers only from another stream, so only consumer
// info tells the two apart.
func looksHeadersOnly(m jetstream.Msg) bool {
	size := m.Headers().Get(nats.MsgSize)
	return len(m.Data()) == 0 && size != "" && size != "0"
}

// deliversHeadersOnly reads from consumer info whether the durable now
// delivers headers only, as it can after setup: edited in place, or
// replaced by one that does.
func (s *Sink) deliversHeadersOnly(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.tune.requestTimeout)
	defer cancel()
	info, err := s.cons.Info(ctx)
	if err != nil {
		return false, err
	}
	return info.Config.HeadersOnly, nil
}

// giveBack naks first and everything the pull still delivers after it, in
// order, until the pull ends or ctx is done. A nak without a delay puts
// them ahead of newer messages for the next pull.
func giveBack(ctx context.Context, first jetstream.Msg, ch <-chan jetstream.Msg) {
	_ = first.Nak()
	for {
		select {
		case m, ok := <-ch:
			if !ok {
				return
			}
			_ = m.Nak()
		case <-ctx.Done():
			return
		}
	}
}

// pullFailed handles a pull that failed, counting it in "pull_errors".
//
// A pull the credential may not send parks "pull-denied", and one the
// server refused for a reason waiting won't change, such as a bad request,
// parks "pull-rejected". Both keep what is held, and leave the durable to be
// set up again by the next Run, which reads its limits anew.
//
// A durable that doesn't exist answers a pull with no responders, exactly as
// one does during a leader election, so only no responders that lasts
// goneAfter, or a pull the server ended because the durable was deleted,
// has consumer info read to tell the two apart. A durable that is gone parks
// "consumer-gone", and letGo reports that what was pulled is let go with it.
//
// Any other failure is transient (transientPull): it is retried with a
// backoff, so an outage of NATS itself heals without an operator.
func (s *Sink) pullFailed(ctx context.Context, err error, p *pullState) (park error, letGo bool) {
	s.pub.Add(counterPullErrors, 1)
	if p.backoff.limit == 0 {
		p.backoff = backoff{base: s.tune.retryBase, limit: s.tune.pullRetryMax}
	}
	switch {
	case errors.Is(err, errPullDenied):
		log.Printf("sink: %v", err)
		return s.refusePulls(reasonPullDenied), false
	case errors.Is(err, errHeadersOnly):
		log.Printf("sink: durable %q on stream %q now delivers headers only; a sink needs payloads",
			s.spec.Durable, s.spec.Stream)
		return s.refusePulls(reasonDurableIncompatible), false
	case errors.Is(err, errHeadersOnlyUnchecked):
		log.Printf("sink: %v", err)
		return s.refusePulls(reasonDurableUnavailable), false
	case errors.Is(err, errSubscribeDenied), errors.Is(err, errSubscribeRefused):
		log.Printf("sink: %v", err)
		_ = s.sub.Unsubscribe()
		s.sub = nil // resubscribed by the next Run
		if errors.Is(err, errSubscribeRefused) {
			return s.park(reasonSubscribeFailed, 0, false), false
		}
		return s.park(reasonSubscribeDenied, 0, false), false
	}
	if !s.core() {
		check := false
		switch {
		case errors.Is(err, nats.ErrNoResponders):
			if p.noRespondSince.IsZero() {
				p.noRespondSince = time.Now()
			}
			check = time.Since(p.noRespondSince) >= s.tune.goneAfter
		case errors.Is(err, jetstream.ErrConsumerDeleted), errors.Is(err, jetstream.ErrConsumerNotFound):
			check = true
		}
		if check && s.consumerGone(ctx) {
			return s.goneDurable(), true
		}
		if !transientPull(err) {
			log.Printf("sink: pull refused: %v", err)
			return s.refusePulls(reasonPullRejected), false
		}
	}
	delay := p.backoff.next()
	log.Printf("sink: pull failed: %v; retrying in %s", err, delay)
	sleep(ctx, delay)
	return nil, false
}

// transientPull reports whether a pull that failed with err can succeed
// later without anyone changing anything: no responders, a timeout, a leader
// change, a server shutting down, a connection lost, too many pulls waiting.
// Anything else, such as a bad request or a pull larger than the durable's
// limits allow, is not.
func transientPull(err error) bool {
	for _, t := range []error{
		nats.ErrNoResponders, nats.ErrTimeout, context.DeadlineExceeded,
		jetstream.ErrNoHeartbeat, jetstream.ErrConsumerLeadershipChanged, jetstream.ErrServerShutdown,
		jetstream.ErrConsumerDeleted, jetstream.ErrConsumerNotFound,
		nats.ErrConnectionClosed, nats.ErrConnectionDraining, nats.ErrConnectionReconnecting,
		nats.ErrDisconnected, nats.ErrNoServers, nats.ErrStaleConnection, nats.ErrSlowConsumer,
	} {
		if errors.Is(err, t) {
			return true
		}
	}
	// A 409 with no error of its own in nats.go.
	return strings.Contains(err.Error(), "Exceeded MaxWaiting")
}

// refusePulls parks on a pull that won't succeed as things are, leaving the
// durable to be set up again, and its limits read again, by the next Run.
func (s *Sink) refusePulls(reason string) error {
	s.mu.Lock()
	s.cons = nil
	s.mu.Unlock()
	return s.park(reason, 0, false)
}

var (
	errPullDenied       = errors.New("the credential may not send a pull request to the durable")
	errSubscribeDenied  = errors.New("the credential may not subscribe to the subject")
	errSubscribeRefused = errors.New("the server refused the subscription: the connection is at its subscription limit")

	errHeadersOnly          = errors.New("the durable delivers headers only")
	errHeadersOnlyUnchecked = errors.New("a message came without its payload, and consumer info could not be read to tell why")
)

// denied returns an error wrapping want if the connection has reported a
// permissions violation naming what, a quoted subject, since it reported
// before. nats.go reports a denied publish or subscription only so, and
// keeps only its last such error: a later one hides it, and the denial is
// then found on the next try.
func denied(nc *nats.Conn, before error, what string, want error) error {
	last := nc.LastError()
	if newError(last, before) && errors.Is(last, nats.ErrPermissionViolation) && strings.Contains(last.Error(), what) {
		return fmt.Errorf("%w: %w", want, last)
	}
	return nil
}

// overSubLimit returns an error wrapping errSubscribeRefused if the
// connection has reported, since it reported before, that the server
// refused a subscription for the subscription limit. The report names no
// subject, so it is taken to be the Sink's: a subscription the server
// refused leaves the connection short of one anyway. nats.go reports every
// such refusal as the same error value, so one is seen only when the
// connection's last error was something else: a resume while the
// connection is still at its limit goes back to waiting for messages.
func overSubLimit(nc *nats.Conn, before error) error {
	last := nc.LastError()
	if newError(last, before) && errors.Is(last, nats.ErrMaxSubscriptionsExceeded) {
		return fmt.Errorf("%w: %w", errSubscribeRefused, last)
	}
	return nil
}

// newError reports whether last is a different error value from before.
// nats.go stores a new value for each permissions violation it reports.
func newError(last, before error) bool {
	if last == nil {
		return false
	}
	if before == nil {
		return true
	}
	if t := reflect.TypeOf(last); t != reflect.TypeOf(before) || !t.Comparable() {
		return true
	}
	return last != before
}

// consumerGone reports whether consumer info says the durable, or its
// stream, doesn't exist. Any other answer, or none, is not proof that it is
// gone.
func (s *Sink) consumerGone(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, s.tune.requestTimeout)
	defer cancel()
	_, err := s.cons.Info(ctx)
	return errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound)
}

// goneDurable parks on a deleted durable, or one whose stream was deleted.
// Nothing it delivered can be acked any more, so nothing is held; Run,
// called again, sets the durable up anew, which creates it, and its stream,
// again if Config.Consumer allows.
func (s *Sink) goneDurable() error {
	log.Printf("sink: durable %q on stream %q no longer exists", s.spec.Durable, s.spec.Stream)
	s.release()
	s.mu.Lock()
	s.cons = nil
	pub := s.pub
	s.mu.Unlock()
	// Status reads the durable no more, so its last counts would stay.
	pub.SetPending(0, 0)
	return s.park(reasonConsumerGone, 0, false)
}

// keepalive sends InProgress for every tracked message each interval, so
// the server doesn't redeliver what the Sink holds (D-18).
func (s *Sink) keepalive(ctx context.Context) {
	t := time.NewTimer(s.keepaliveEvery())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.keepKick:
			// The interval shrank: send now, then keep the new pace.
			t.Stop()
		}
		s.trackMu.Lock()
		msgs := make([]jetstream.Msg, 0, len(s.tracked))
		for e := range s.tracked {
			msgs = append(msgs, e.js)
		}
		s.trackMu.Unlock()

		var failed int
		var first error
		for _, m := range msgs {
			// One acked meanwhile reports ErrMsgAlreadyAckd; the server
			// ignores InProgress for one it no longer tracks.
			if err := m.InProgress(); err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
				failed++
				first = err
			}
		}
		if failed > 0 {
			log.Printf("sink: InProgress failed for %d held messages: %v", failed, first)
			s.mu.Lock()
			pub := s.pub
			s.mu.Unlock()
			pub.Add(counterProgressErrors, int64(failed))
		}
		t.Reset(s.keepaliveEvery())
	}
}

// setKeepEvery sets the InProgress interval, and wakes keepalive at once
// when it shrinks, so held messages don't wait out the old interval.
func (s *Sink) setKeepEvery(every time.Duration) {
	s.mu.Lock()
	shrank := s.keepEvery > 0 && every < s.keepEvery
	s.keepEvery = every
	s.mu.Unlock()
	if shrank {
		select {
		case s.keepKick <- struct{}{}:
		default:
		}
	}
}

func (s *Sink) keepaliveEvery() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keepEvery <= 0 {
		return defaultAckWait / 3
	}
	return s.keepEvery
}

// reportPending reads consumer info each status interval, parked or not,
// and reports the durable's num_pending and ack_pending in the status
// cursor (spec/sink.md, "Status"). It also takes the InProgress interval
// from the durable's config as it is now, so an AckWait lowered on the live
// durable is followed within a status interval while the Sink has the
// durable set up.
func (s *Sink) reportPending(ctx context.Context) {
	t := time.NewTicker(s.tune.statusInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.mu.Lock()
		cons, pub := s.cons, s.pub
		s.mu.Unlock()
		if cons == nil {
			continue
		}
		ictx, cancel := context.WithTimeout(ctx, s.tune.requestTimeout)
		info, err := cons.Info(ictx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("sink: consumer info for status: %v", err)
			}
			continue
		}
		pub.SetPending(int64(info.NumPending), int64(info.NumAckPending))
		s.setKeepEvery(keepaliveInterval(info.Config))
	}
}
