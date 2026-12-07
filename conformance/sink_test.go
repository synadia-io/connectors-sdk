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

package conformance

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/synadia-io/connectors-sdk/conformance/sinksuite"
)

// TestSink enforces spec/sink.md against testconn's sink mode (README.md,
// "Sink mode"), through the scenarios of conformance/sinksuite: the same
// ones a connector's own sink imports and runs against itself.
func TestSink(t *testing.T) {
	sinksuite.Run(t, sinksuite.Suite{
		Bin: testconnBin(t),
		Config: func(tg sinksuite.Target) any {
			return testconnConfig(tg.Subject, map[string]any{
				"mode":            "sink",
				"stream":          tg.Stream,
				"durable":         tg.Durable,
				"retry_budget_ms": tg.RetryBudget.Milliseconds(),
				"output":          testconnOutput(tg),
			})
		},
		PoisonPayload: []byte("poison"),
		RetryPayload:  []byte("retry"),
		KillPayload:   []byte("kill-after-write"),
		SlowPayload:   []byte("slow"),
		ReadBack:      readTestconnOutput,
	})
}

// testconnOutput is the file testconn's sink writes to for tg.
func testconnOutput(tg sinksuite.Target) string { return filepath.Join(tg.Dir, "out.txt") }

// readTestconnOutput reads back what testconn's sink wrote: one
// "<seq> <payload>" line per write. A last line without its newline is a
// write still in progress, and is left out.
func readTestconnOutput(t testing.TB, tg sinksuite.Target) [][]byte {
	t.Helper()
	data, err := os.ReadFile(testconnOutput(tg))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	for {
		line, rest, ok := bytes.Cut(data, []byte("\n"))
		if !ok {
			return out
		}
		data = rest
		seq, payload, ok := bytes.Cut(line, []byte(" "))
		if _, err := strconv.ParseUint(string(seq), 10, 64); !ok || err != nil {
			t.Fatalf("testconn output line %q is not \"<seq> <payload>\"", line)
		}
		out = append(out, payload)
	}
}
