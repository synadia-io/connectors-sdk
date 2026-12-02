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
	"testing"
	"time"

	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestMessage_CarriesTheStoredIdentity guards what a Handler needs to name
// a write after the stored message: on a durable, the stream, domain and
// timestamp the message's metadata reports, the same on a redelivery; on
// core NATS, none of them.
func TestMessage_CarriesTheStoredIdentity(t *testing.T) {
	t.Run("durable", func(t *testing.T) {
		opts := natstest.DefaultTestOptions
		opts.Port = -1
		opts.JetStream = true
		opts.StoreDir = t.TempDir()
		opts.JetStreamDomain = "hub"
		// The server names its domain in a message's metadata only in the
		// second ack reply format.
		opts.FeatureFlags = map[string]bool{"js_ack_fc_v2": true}
		e := envOn(t, startServer(t, &opts).ClientURL())
		e.stream()
		e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 300 * time.Millisecond})
		e.publish("1")
		st, err := e.js.Stream(context.Background(), testStream)
		if err != nil {
			t.Fatal(err)
		}
		stored, err := st.GetMsg(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}

		// The first reader fails the write and drains, leaving the message
		// for the server to deliver again to the next reader.
		first := &recorder{decide: func(_ int, msgs []sink.Message) []sink.Outcome {
			return all(len(msgs), sink.Retry("busy"))
		}}
		r := e.run(newSink(t, sink.Config{Handler: first.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
		first.waitCalls(t, 1)
		if err := r.stop(); err != nil {
			t.Fatalf("drain: %v", err)
		}
		next := &recorder{}
		e.run(newSink(t, sink.Config{Handler: next.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}))
		next.waitCalls(t, 1)
		e.waitInfo("the redelivery acked", func(i *jetstream.ConsumerInfo) bool {
			return i.Delivered.Consumer == 2 && i.NumAckPending == 0
		})
		for i, m := range []sink.Message{first.call(0)[0], next.call(0)[0]} {
			if m.Seq != 1 || m.Stream != testStream || m.Domain != "hub" || !m.Timestamp.Equal(stored.Time) {
				t.Errorf("delivery %d: seq, stream, domain, timestamp = %d, %q, %q, %s; want 1, %q, %q, %s",
					i+1, m.Seq, m.Stream, m.Domain, m.Timestamp, testStream, "hub", stored.Time)
			}
		}
	})

	t.Run("core", func(t *testing.T) {
		e := newEnv(t)
		rec := &recorder{}
		e.run(newSink(t, sink.Config{Handler: rec.handle, Subject: "c.>", MaxCount: 1}))
		e.publishCore("c.a", "1")
		rec.waitCalls(t, 1)
		if m := rec.call(0)[0]; m.Seq != 1 || m.Stream != "" || m.Domain != "" || !m.Timestamp.IsZero() {
			t.Errorf("seq, stream, domain, timestamp = %d, %q, %q, %s; want 1 and the rest empty",
				m.Seq, m.Stream, m.Domain, m.Timestamp)
		}
	})
}
