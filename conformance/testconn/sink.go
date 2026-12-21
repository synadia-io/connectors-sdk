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

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/synadia-io/connectors-sdk/sdk-go/jsresource"
	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
)

// The payloads sink mode answers specially (README.md, "Sink mode").
const (
	payloadPoison         = "poison"
	payloadRetry          = "retry"
	payloadKillAfterWrite = "kill-after-write"
	payloadSlow           = "slow"
)

// slowWrite is how long the write of a "slow" message takes: long enough
// for a SIGTERM sent a second after its delivery to land mid-write, and
// short enough to finish well inside the handler's share of the drain
// (sdk-go/sink cancels the handler's ctx a second before the harness's
// drain deadline, Runtime.ShutdownContext).
const slowWrite = 5 * time.Second

// sinkFixture is testconn's sink mode (`mode: sink`): a sink on sdk-go/sink
// whose external system is the output file. It writes each message as the
// line "<seq> <payload>", one batch of one message at a time, and answers
// the payloads above as the fixture contract describes, so
// conformance/sinksuite can drive every part of spec/sink.md.
type sinkFixture struct {
	cfg  *Config
	sink *sink.Sink

	// resumes counts the admin resumes. A "retry" message fails until a
	// resume comes after its first failure.
	resumes atomic.Int64

	mu       sync.Mutex
	failedAt map[uint64]int64 // a "retry" message's seq: resumes at its first failure
}

func newSinkFixture(cfg *Config) *sinkFixture {
	f := &sinkFixture{cfg: cfg, failedAt: map[uint64]int64{}}
	f.sink = sink.NewFunc(f.load)
	return f
}

// load turns the loaded config document into the sink's Config. A missing
// field parks the sink with "config-invalid".
func (f *sinkFixture) load(*runtime.Runtime) (sink.Config, error) {
	c := f.cfg
	switch {
	case c.Subject == "":
		return sink.Config{}, errors.New("sink mode: subject is not set")
	case c.Stream == "":
		return sink.Config{}, errors.New("sink mode: stream is not set")
	case c.Durable == "":
		return sink.Config{}, errors.New("sink mode: durable is not set")
	case c.Output == "":
		return sink.Config{}, errors.New("sink mode: output is not set")
	case c.RetryBudgetMS < 0:
		return sink.Config{}, errors.New("sink mode: retry_budget_ms is negative")
	}
	return sink.Config{
		Handler: f.write,
		Consumer: jsresource.ConsumerSpec{
			Stream: c.Stream, Durable: c.Durable, Filters: []string{c.Subject},
		},
		MaxCount:    1,
		RetryBudget: time.Duration(c.RetryBudgetMS) * time.Millisecond,
	}, nil
}

// resume wraps the sink's Resume hook: it records the resume, so a held
// "retry" message succeeds when Run, entered again, retries it.
func (f *sinkFixture) resume(ctx context.Context, rt *runtime.Runtime) error {
	f.resumes.Add(1)
	return f.sink.Resume(ctx, rt)
}

// write is the sink's Handler. It writes the batch in stream order and
// stops at the first message it doesn't write; the messages after that one
// are reported Retry, and the sink writes them again with the rest.
func (f *sinkFixture) write(ctx context.Context, msgs []sink.Message) []sink.Outcome {
	out := make([]sink.Outcome, len(msgs))
	for i := range out {
		out[i] = sink.Retry("blocked")
	}
	for i, m := range msgs {
		o, ok := f.writeOne(ctx, m)
		out[i] = o
		if !ok {
			break
		}
	}
	return out
}

// writeOne writes m, and reports whether it did.
func (f *sinkFixture) writeOne(ctx context.Context, m sink.Message) (sink.Outcome, bool) {
	line := fmt.Appendf(nil, "%d %s\n", m.Seq, m.Data)
	switch string(m.Data) {
	case payloadPoison:
		return sink.Poison("write-rejected"), false
	case payloadRetry:
		if !f.released(m.Seq) {
			return sink.Retry("unavailable"), false
		}
	case payloadKillAfterWrite:
		// Killed once, on the first delivery: a delivery after the
		// restart finds its line already written, writes it again (the
		// repeated write of D-17), and is acked like any other.
		again, err := f.written(line)
		if err != nil {
			log.Printf("testconn: sink: read %s: %v", f.cfg.Output, err)
			return sink.Retry("read-failed"), false
		}
		if !again {
			if err := f.appendLine(line); err != nil {
				log.Printf("testconn: sink: write %s: %v", f.cfg.Output, err)
				return sink.Retry("write-failed"), false
			}
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {} // never acked: the process is gone
		}
	case payloadSlow:
		t := time.NewTimer(slowWrite)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return sink.Retry("timeout"), false
		}
	}
	if err := f.appendLine(line); err != nil {
		log.Printf("testconn: sink: write %s: %v", f.cfg.Output, err)
		return sink.Retry("write-failed"), false
	}
	return sink.Written(), true
}

// released reports whether the "retry" message seq may now be written: a
// resume has come since it first failed. It stays released, so a write
// that then fails is retried without another resume.
func (f *sinkFixture) released(seq uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	at, ok := f.failedAt[seq]
	if !ok {
		f.failedAt[seq] = f.resumes.Load()
		return false
	}
	return f.resumes.Load() > at
}

// appendLine appends line to the output file with one write, which
// survives a SIGKILL right after it.
func (f *sinkFixture) appendLine(line []byte) error {
	file, err := os.OpenFile(f.cfg.Output, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(line); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

// written reports whether the output file already holds line.
func (f *sinkFixture) written(line []byte) (bool, error) {
	file, err := os.Open(f.cfg.Output)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = file.Close() }()
	want := bytes.TrimSuffix(line, []byte("\n"))
	sc := bufio.NewScanner(file)
	for sc.Scan() {
		if bytes.Equal(sc.Bytes(), want) {
			return true, nil
		}
	}
	return false, sc.Err()
}
