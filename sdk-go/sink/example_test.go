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
	"os"
	"time"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// exampleConfig is a sink connector's config document.
type exampleConfig struct {
	Endpoint   string `json:"endpoint" schema:"required"`
	Stream     string `json:"stream" schema:"required"`
	Durable    string `json:"durable" schema:"required"`
	BatchCount int    `json:"batch_count" schema:"default=100"`
	BatchBytes int    `json:"batch_bytes" schema:"default=1048576"`
	BatchAgeMs int    `json:"batch_age_ms" schema:"default=1000"`
}

// A sink connector deployed with a config document: its Sink is built before
// runtime.Main, which loads the document, and gets its Config on the first
// Run, with that Run's Runtime for counters of its own.
func ExampleNewFunc() {
	cfg := &exampleConfig{}
	s := sink.NewFunc(func(rt *runtime.Runtime) (sink.Config, error) {
		if cfg.Endpoint == "" {
			return sink.Config{}, errors.New("endpoint is not set")
		}
		return sink.Config{
			Handler: func(ctx context.Context, msgs []sink.Message) []sink.Outcome {
				out := make([]sink.Outcome, len(msgs))
				for i := range msgs {
					out[i] = sink.Written() // write msgs[i] to cfg.Endpoint
				}
				rt.Status.Add("endpoint_requests", 1)
				return out
			},
			Consumer: jsresource.ConsumerSpec{Stream: cfg.Stream, Durable: cfg.Durable},
			MaxCount: cfg.BatchCount, MaxBytes: cfg.BatchBytes,
			MaxAge: time.Duration(cfg.BatchAgeMs) * time.Millisecond,
		}, nil
	})
	os.Exit(runtime.Main("example-sink", "", cfg, []string{"status", "park"}, runtime.Hooks{
		Run: s.Run, Resume: s.Resume, Skip: s.Skip,
	}))
}
