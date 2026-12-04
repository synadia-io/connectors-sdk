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
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestPull_TransientFailuresAreRetried guards that a pull failing in a way
// that clears by waiting (a leader change, a timeout, a lost connection, a
// server shutting down, too many pulls waiting) is retried without a park,
// and counted in pull_errors.
func TestPull_TransientFailuresAreRetried(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1})
	w := wrapWith(t, s)
	w.failFetches(jetstream.ErrConsumerLeadershipChanged, context.DeadlineExceeded, nats.ErrConnectionClosed,
		jetstream.ErrServerShutdown, errors.New("nats: Exceeded MaxWaiting of 512"))
	r := e.run(s)

	rec.waitCalls(t, 1)
	r.running()
	if got := counter(e.rt, "pull_errors"); got != 5 {
		t.Errorf("pull_errors = %d, want 5", got)
	}
}

// TestPull_BadRequestParks guards that a pull the server refuses as a bad
// request parks at once, instead of being retried for ever behind a running
// status.
func TestPull_BadRequestParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	s := newSink(t, sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1})
	w := wrapWith(t, s)
	w.failFetches(jetstream.ErrBadRequest)
	r := e.run(s)

	if got := r.parked(); got != "pull-rejected" {
		t.Fatalf("reason = %q, want pull-rejected", got)
	}
	if got := counter(e.rt, "pull_errors"); got != 1 {
		t.Errorf("pull_errors = %d, want 1", got)
	}
	r.resume()
	rec.waitCalls(t, 1)
}

// TestPull_LimitLoweredUnderTheSinkParks guards a refusal from a real
// server: the durable's MaxRequestBatch lowered while the Sink runs makes
// its pulls too large. The Sink parks pull-rejected holding what it pulled,
// and resume, which reads the durable's limits again, writes everything.
func TestPull_LimitLoweredUnderTheSinkParks(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, MaxRequestBatch: 10})

	rec := &recorder{}
	r := e.run(newSink(t, sink.Config{
		Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 5, MaxAge: 300 * time.Millisecond,
	}))
	e.waitInfo("the Sink's pull", func(i *jetstream.ConsumerInfo) bool { return i.NumWaiting > 0 })
	cfg := e.info().Config
	cfg.MaxRequestBatch = 1
	if _, err := e.js.UpdateConsumer(context.Background(), testStream, cfg); err != nil {
		t.Fatalf("UpdateConsumer: %v", err)
	}
	e.publish("1", "2", "3")

	if got := r.parked(); got != "pull-rejected" {
		t.Fatalf("reason = %q, want pull-rejected", got)
	}
	if info := e.info(); info.NumAckPending != 1 {
		t.Errorf("ack pending = %d, want 1: the message pulled before the refusal is held", info.NumAckPending)
	}
	r.resume()
	e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 3 })
	r.running()
}

// TestPull_DeniedParks guards that a pull the credential may not send, which
// the server drops and reports only to the connection, parks pull-denied.
func TestPull_DeniedParks(t *testing.T) {
	e := envDenied(t, server.Permissions{Publish: &server.SubjectPermission{
		Deny: []string{"$JS.API.CONSUMER.MSG.NEXT." + testStream + "." + testDurable},
	}})
	e.stream()
	e.publish("1")

	r := e.run(newSink(t, sink.Config{
		Handler: (&recorder{}).handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1,
	}, sink.Tuning{IdleWait: 100 * time.Millisecond}))
	if got := r.parked(); got != "pull-denied" {
		t.Errorf("reason = %q, want pull-denied", got)
	}
}

// TestCore_SubscribeDeniedParks guards the same on core NATS: a
// subscription the credential may not make receives nothing, and parks
// subscribe-denied.
func TestCore_SubscribeDeniedParks(t *testing.T) {
	e := envDenied(t, server.Permissions{Subscribe: &server.SubjectPermission{Deny: []string{"c.>"}}})
	r := e.run(newSink(t, sink.Config{Handler: (&recorder{}).handle, Subject: "c.>", MaxCount: 1},
		sink.Tuning{IdleWait: 100 * time.Millisecond}))
	if got := r.parked(); got != "subscribe-denied" {
		t.Errorf("reason = %q, want subscribe-denied", got)
	}
}

// TestKeepalive_FailuresAreCounted guards progress_errors: InProgress that
// fails to send shows in the status while the Sink runs on.
func TestKeepalive_FailuresAreCounted(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 300 * time.Millisecond})
	e.publish("1")

	release := make(chan struct{})
	handler := func(_ context.Context, msgs []sink.Message) []sink.Outcome {
		<-release
		return all(len(msgs), sink.Written())
	}
	s := newSink(t, sink.Config{Handler: handler, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1})
	w := wrapWith(t, s)
	w.failProg.Store(true)
	r := e.run(s)

	waitFor(t, "progress_errors", func() bool { return counter(e.rt, "progress_errors") >= 2 })
	close(release)
	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
	r.running()
}

// TestCore_SubscriptionLimitParks guards that a subscription the server
// refuses for the connection's subscription limit parks subscribe-failed,
// rather than leaving the Sink running with nothing to receive.
func TestCore_SubscriptionLimitParks(t *testing.T) {
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.MaxSubs = 1
	e := envOn(t, startServer(t, &opts).ClientURL())
	if _, err := e.nc.SubscribeSync("other.subject"); err != nil { // takes the one allowed
		t.Fatal(err)
	}
	r := e.run(newSink(t, sink.Config{Handler: (&recorder{}).handle, Subject: "c.>", MaxCount: 1},
		sink.Tuning{IdleWait: 100 * time.Millisecond}))
	if got := r.parked(); got != "subscribe-failed" {
		t.Errorf("reason = %q, want subscribe-failed", got)
	}
}
