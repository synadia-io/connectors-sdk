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
	"slices"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// TestNewFunc_LoadsTheConfigOnTheFirstRun guards a Sink built before its
// Config is known: the func is called on the first Run, not before and not
// again, with that Run's Runtime, and until then Resume does nothing and Skip
// is refused, as for a Sink that isn't parked.
func TestNewFunc_LoadsTheConfigOnTheFirstRun(t *testing.T) {
	e := newEnv(t)
	e.stream()

	var loads atomic.Int32
	var gotRT atomic.Pointer[runtime.Runtime]
	rec := &recorder{decide: func(call int, msgs []sink.Message) []sink.Outcome {
		if call == 0 {
			return all(len(msgs), sink.Poison("bad-row"))
		}
		return all(len(msgs), sink.Written())
	}}
	s := sink.NewFunc(func(rt *runtime.Runtime) (sink.Config, error) {
		loads.Add(1)
		gotRT.Store(rt)
		return sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}, nil
	})
	sink.Tune(s, testTuning)

	if err := s.Resume(context.Background(), e.rt); err != nil {
		t.Errorf("Resume before the first Run = %v, want nil", err)
	}
	if err := s.Skip(context.Background(), e.rt, "1"); err == nil {
		t.Error("Skip before the first Run: error = nil, want one")
	}
	if n := loads.Load(); n != 0 {
		t.Fatalf("the func was called %d times before Run, want 0", n)
	}

	r := e.run(s)
	e.publish("1")
	if got := r.parked(); got != "bad-row seq=1" {
		t.Fatalf("reason = %q, want bad-row seq=1", got)
	}
	r.resume()
	e.waitInfo("the ack", func(i *jetstream.ConsumerInfo) bool { return i.AckFloor.Stream == 1 })
	if n := loads.Load(); n != 1 {
		t.Errorf("the func was called %d times, want once: the Config stays for the process", n)
	}
	if got := gotRT.Load(); got != e.rt {
		t.Errorf("the func got Runtime %p, want the one Run was handed, %p", got, e.rt)
	}
}

// TestNewFunc_ParksUntilTheConfigLoads guards that a func that fails, or a
// Config New would refuse, parks config-invalid instead of failing the
// process, and that the Run after a resume tries again.
func TestNewFunc_ParksUntilTheConfigLoads(t *testing.T) {
	e := newEnv(t)
	e.stream()
	e.publish("1")

	rec := &recorder{}
	var loads atomic.Int32
	s := sink.NewFunc(func(*runtime.Runtime) (sink.Config, error) {
		switch loads.Add(1) {
		case 1:
			return sink.Config{}, errors.New("the external system's address is not set")
		case 2:
			return sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{})}, nil // no MaxCount
		}
		return sink.Config{Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}), MaxCount: 1}, nil
	})
	sink.Tune(s, testTuning)
	r := e.run(s)

	for i := range 2 {
		if got := r.parked(); got != "config-invalid" {
			t.Fatalf("park %d: reason = %q, want config-invalid", i+1, got)
		}
		if err := s.Skip(r.ctx, r.rt, "1"); err == nil {
			t.Error("Skip on config-invalid: error = nil, want one, since the reason names no message")
		}
		r.resume()
	}
	if got := rec.waitCalls(t, 1); !slices.Equal(got[0], []uint64{1}) {
		t.Errorf("first batch = %v, want [1]", got[0])
	}
	r.running()
	if n := loads.Load(); n != 3 {
		t.Errorf("the func was called %d times, want 3", n)
	}
	if got := counter(e.rt, "parked"); got != 2 {
		t.Errorf("parked = %d, want 2", got)
	}
}
