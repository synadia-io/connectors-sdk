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
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/synadia-io/connectors-sdk/sdk-go/identity"
	"github.com/synadia-io/connectors-sdk/sdk-go/runtime"
	"github.com/synadia-io/connectors-sdk/sdk-go/sink"
	"github.com/synadia-io/connectors-sdk/sdk-go/status"
)

// TestBatch_NoMessageLostToALatentLink guards that a pull is never given up
// on while the server may still send it messages. Were it, a message the
// server sent near the pull's end would be counted as delivered but never
// reach the Sink, and come back after AckWait, behind later batches: out of
// stream order, at the cost of a delivery.
func TestBatch_NoMessageLostToALatentLink(t *testing.T) {
	for _, oneWay := range []time.Duration{time.Millisecond, 15 * time.Millisecond} {
		t.Run(oneWay.String(), func(t *testing.T) {
			e := newLatentEnv(t, oneWay)
			e.stream()
			e.durable(jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * time.Second})

			rec := &recorder{}
			e.run(newSink(t, sink.Config{
				Handler: rec.handle, Consumer: spec(jetstream.ConsumerConfig{}),
				MaxCount: 1000, MaxAge: 100 * time.Millisecond,
			}))

			const total = 300
			for range total {
				if _, err := e.js.PublishAsync("s.x", []byte("m")); err != nil {
					t.Fatal(err)
				}
				time.Sleep(2 * time.Millisecond)
			}
			<-e.js.PublishAsyncComplete()

			info := e.waitInfo("every message acked", func(i *jetstream.ConsumerInfo) bool {
				return i.AckFloor.Stream == total
			})
			if info.Delivered.Consumer != total {
				t.Errorf("deliveries = %d for %d messages: %d redelivered", info.Delivered.Consumer, total,
					info.Delivered.Consumer-total)
			}
			var last uint64
			for _, c := range rec.seqs() {
				for _, q := range c {
					if q <= last {
						t.Fatalf("seq %d handed after seq %d: out of stream order", q, last)
					}
					last = q
				}
			}
		})
	}
}

// newLatentEnv is newEnv with oneWay latency each way between the Sink's
// connection and the server. The test's own connection is direct.
func newLatentEnv(t *testing.T, oneWay time.Duration) *env {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := startServer(t, &opts)
	u, err := url.Parse(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	connect := func(url string) *nats.Conn {
		nc, err := nats.Connect(url, nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
		if err != nil {
			t.Fatalf("nats.Connect: %v", err)
		}
		t.Cleanup(nc.Close)
		return nc
	}
	nc, obs := connect(latencyProxy(t, u.Host, oneWay)), connect(srv.ClientURL())
	js, err := jetstream.New(obs)
	if err != nil {
		t.Fatal(err)
	}
	id := identity.Identity{Namespace: "test", ConnectorID: "sink-1", InstanceID: "sink-1"}
	return &env{
		t: t, nc: nc, obs: obs, js: js,
		rt: &runtime.Runtime{ID: id, Conn: nc, Status: status.NewPublisher(nc, id)},
	}
}

// latencyProxy forwards TCP connections to target, delaying every chunk by
// oneWay in each direction, and returns its URL.
func latencyProxy(t *testing.T, target string, oneWay time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns []net.Conn
	)
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", target)
			if err != nil {
				_ = c.Close()
				return
			}
			mu.Lock()
			conns = append(conns, c, s)
			mu.Unlock()
			delayPipe(&wg, s, c, oneWay)
			delayPipe(&wg, c, s, oneWay)
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return "nats://" + ln.Addr().String()
}

// delayPipe copies src to dst, holding each chunk until delay after it was
// read.
func delayPipe(wg *sync.WaitGroup, dst, src net.Conn, delay time.Duration) {
	type chunk struct {
		at   time.Time
		data []byte
	}
	ch := make(chan chunk, 1<<16)
	wg.Go(func() {
		defer close(ch)
		buf := make([]byte, 64<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				ch <- chunk{at: time.Now(), data: append([]byte(nil), buf[:n]...)}
			}
			if err != nil {
				return
			}
		}
	})
	wg.Go(func() {
		defer func() { _ = dst.Close() }()
		for c := range ch {
			time.Sleep(time.Until(c.at.Add(delay)))
			if _, err := dst.Write(c.data); err != nil {
				_, _ = io.Copy(io.Discard, src)
				return
			}
		}
	})
}
