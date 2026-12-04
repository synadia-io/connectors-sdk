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
	"net"
	"testing"
	"time"

	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestSetup_RetriesUntilJetStreamAnswers guards that a durable which can't
// be set up for a while, as during a restart or a leader election, is
// retried rather than parked on the first timeout.
func TestSetup_RetriesUntilJetStreamAnswers(t *testing.T) {
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := startServer(t, &opts)
	e := envOn(t, srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(20*time.Millisecond))
	e.stream()

	// JetStream goes away before the Sink starts, and comes back on the
	// same port and store.
	opts.Port = srv.Addr().(*net.TCPAddr).Port
	srv.Shutdown()
	srv.WaitForShutdown()

	rec := &recorder{}
	durable := spec(jetstream.ConsumerConfig{})
	durable.Timeout = 100 * time.Millisecond
	r := e.run(newSink(t, sink.Config{Handler: rec.handle, Consumer: durable, MaxCount: 1}))
	time.Sleep(500 * time.Millisecond)
	r.running()

	startServer(t, &opts)
	waitFor(t, "the reconnect", func() bool { return e.obs.IsConnected() && e.nc.IsConnected() })
	e.publish("1")
	rec.waitCalls(t, 1)
	r.running()
}

// TestSetup_ParksUnavailableOnceTheBudgetIsSpent guards that a durable that
// stays out of reach parks durable-unavailable, after RetryBudget, not at
// once.
func TestSetup_ParksUnavailableOnceTheBudgetIsSpent(t *testing.T) {
	e := envWithoutJetStream(t)
	start := time.Now()
	r := e.run(newSink(t, sink.Config{
		Handler: (&recorder{}).handle, Consumer: spec(jetstream.ConsumerConfig{}),
		MaxCount: 1, RetryBudget: 400 * time.Millisecond,
	}))
	if got := r.parked(); got != "durable-unavailable" {
		t.Errorf("reason = %q, want durable-unavailable", got)
	}
	if took := time.Since(start); took < 400*time.Millisecond {
		t.Errorf("parked after %s, want no sooner than RetryBudget (400ms)", took)
	}
}

// TestSetup_DrainEndsTheRetries guards that a drain while the durable is
// being retried returns at once.
func TestSetup_DrainEndsTheRetries(t *testing.T) {
	e := envWithoutJetStream(t)
	r := e.run(newSink(t, sink.Config{
		Handler: (&recorder{}).handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1,
	}, sink.Tuning{RetryBase: time.Second}))
	time.Sleep(200 * time.Millisecond)
	r.running()

	start := time.Now()
	if err := r.stop(); err != nil {
		t.Errorf("Run = %v, want nil after a drain", err)
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Errorf("Run took %s to drain", took)
	}
	waitSinkGoroutinesGone(t)
}

// envWithoutJetStream is an env whose server has no JetStream, so every
// JetStream request gets no responders.
func envWithoutJetStream(t *testing.T) *env {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	return envOn(t, startServer(t, &opts).ClientURL())
}
