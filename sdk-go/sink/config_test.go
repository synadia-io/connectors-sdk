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
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestNew_ChecksTheConfig guards New: a Config the Sink can't run with is
// an error at construction, not a park later.
func TestNew_ChecksTheConfig(t *testing.T) {
	h := (&recorder{}).handle
	durable := spec(jetstream.ConsumerConfig{})
	for _, tt := range []struct {
		name string
		cfg  sink.Config
		want string // in the error; "" for none
	}{
		{"durable", sink.Config{Handler: h, Consumer: durable, MaxCount: 1}, ""},
		{"unlimited MaxDeliver", sink.Config{
			Handler: h, Consumer: spec(jetstream.ConsumerConfig{MaxDeliver: -1}), MaxCount: 1,
		}, ""},
		{"core", sink.Config{Handler: h, Subject: "a.*", Queue: "q", MaxCount: 1}, ""},
		{"no handler", sink.Config{Consumer: durable, MaxCount: 1}, "Handler"},
		{"neither", sink.Config{Handler: h, MaxCount: 1}, "Config.Consumer"},
		{"both", sink.Config{Handler: h, Consumer: durable, Subject: "a", MaxCount: 1}, "not both"},
		{"bad stream", sink.Config{
			Handler: h, Consumer: jsresource.ConsumerSpec{Stream: "a.b", Durable: testDurable}, MaxCount: 1,
		}, "stream name"},
		{"bad durable", sink.Config{
			Handler: h, Consumer: jsresource.ConsumerSpec{Stream: testStream, Durable: "a b"}, MaxCount: 1,
		}, "durable name"},
		{"finite MaxDeliver", sink.Config{
			Handler: h, Consumer: spec(jetstream.ConsumerConfig{MaxDeliver: 5}), MaxCount: 1,
		}, "MaxDeliver"},
		{"headers only", sink.Config{
			Handler: h, Consumer: spec(jetstream.ConsumerConfig{HeadersOnly: true}), MaxCount: 1,
		}, "HeadersOnly"},
		{"queue on a durable", sink.Config{Handler: h, Consumer: durable, Queue: "q", MaxCount: 1}, "Queue"},
		{"bad subject", sink.Config{Handler: h, Subject: "a..b", MaxCount: 1}, "subject"},
		{"bad queue", sink.Config{Handler: h, Subject: "a", Queue: "q 1", MaxCount: 1}, "queue"},
		{"no count", sink.Config{Handler: h, Subject: "a"}, "MaxCount"},
		{"negative bytes", sink.Config{Handler: h, Subject: "a", MaxCount: 1, MaxBytes: -1}, "MaxBytes"},
		{"negative age", sink.Config{Handler: h, Subject: "a", MaxCount: 1, MaxAge: -1}, "MaxAge"},
		{"negative budget", sink.Config{Handler: h, Subject: "a", MaxCount: 1, RetryBudget: -1}, "RetryBudget"},
	} {
		_, err := sink.New(tt.cfg)
		switch {
		case tt.want == "" && err != nil:
			t.Errorf("%s: New = %v, want nil", tt.name, err)
		case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
			t.Errorf("%s: New = %v, want an error naming %s", tt.name, err, tt.want)
		}
	}
}

// TestRun_NeedsTheRuntime guards that Run without the harness's Runtime
// fails plainly instead of panicking.
func TestRun_NeedsTheRuntime(t *testing.T) {
	s := newSink(t, sink.Config{Handler: (&recorder{}).handle, Subject: "a", MaxCount: 1})
	if err := s.Run(context.Background(), nil); err == nil {
		t.Error("Run(nil Runtime) = nil, want an error")
	}
}
