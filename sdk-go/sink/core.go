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
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// subscribe subscribes to Config.Subject, unless the Sink is subscribed
// already. The subscription stays while the Sink is parked: what arrives
// meanwhile is kept only as far as the client buffers it (spec/sink.md,
// "Core NATS").
func (s *Sink) subscribe() error {
	if err := s.resubscribe(); err != nil {
		log.Printf("sink: %v", err)
		return s.park(reasonSubscribeFailed, 0, false)
	}
	return nil
}

// resubscribe subscribes unless the subscription is still valid.
func (s *Sink) resubscribe() error {
	if s.sub != nil && s.sub.IsValid() {
		return nil
	}
	var err error
	if s.cfg.Queue != "" {
		s.sub, err = s.nc.QueueSubscribeSync(s.cfg.Subject, s.cfg.Queue)
	} else {
		s.sub, err = s.nc.SubscribeSync(s.cfg.Subject)
	}
	if err != nil {
		s.sub = nil
		return fmt.Errorf("subscribe to %q: %w", s.cfg.Subject, err)
	}
	s.subErr = s.nc.LastError()
	return nil
}

// pullCore reads up to n messages from the subscription, waiting up to wait
// in all (or taking what is buffered, for 0), and numbers each with the
// receive counter.
func (s *Sink) pullCore(ctx context.Context, n int, wait time.Duration, add func(*entry)) (err error) {
	if err := s.resubscribe(); err != nil {
		return err
	}
	// A denied subscription, or one over the subscription limit, is
	// reported only to the connection; it just receives nothing.
	defer func() {
		if err == nil && ctx.Err() == nil {
			err = denied(s.nc, s.subErr, "Subscription to "+strconv.Quote(s.cfg.Subject), errSubscribeDenied)
		}
		if err == nil && ctx.Err() == nil {
			err = overSubLimit(s.nc, s.subErr)
		}
	}()
	next := func() (*nats.Msg, error) { return s.sub.NextMsg(0) }
	if wait > 0 {
		wctx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		next = func() (*nats.Msg, error) { return s.sub.NextMsgWithContext(wctx) }
	}
	for range n {
		m, err := next()
		switch {
		case err == nil:
		case errors.Is(err, nats.ErrSlowConsumer):
			// Reported once after the client dropped messages, which core
			// NATS can't get back.
			log.Printf("sink: the client dropped messages on %q: its buffer overflowed", s.cfg.Subject)
			continue
		case errors.Is(err, nats.ErrTimeout), errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
			return nil
		default:
			return err
		}
		s.recv++
		add(&entry{msg: Message{Subject: m.Subject, Header: m.Header, Data: m.Data, Seq: s.recv}})
	}
	return nil
}
