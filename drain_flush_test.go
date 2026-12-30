// Copyright 2026 The NATS Authors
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

package nats

import (
	"bytes"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// readGate holds server reads until the test releases them.
type readGate struct {
	net.Conn
	held, resume chan struct{}
	captured     bool
}

func (g *readGate) InProcessConn() (net.Conn, error) { return g, nil }

func (g *readGate) Read(p []byte) (int, error) {
	n, e := g.Conn.Read(p)
	if g.captured || e != nil || !bytes.HasPrefix(p[:n], []byte("MSG x ")) {
		return n, e
	}
	for bytes.Count(p[:n], []byte("\r\n")) < 20 && n < len(p) {
		k, err := g.Conn.Read(p[n:])
		n += k
		if err != nil {
			return n, err
		}
	}
	if bytes.Count(p[:n], []byte("MSG x ")) != 10 {
		return n, e
	}
	g.captured = true
	close(g.held)
	<-g.resume
	return n, e
}

// A subscription drain whose flush times out because the client is not reading
// must not remove the subscription: the server may already have sent messages
// that are still in the socket and not counted in the local pending count.
func TestDrainFlushTimeoutKeepsMessages(t *testing.T) {
	s, err := server.NewServer(&server.Options{DontListen: true, NoLog: true, NoSigs: true, WriteDeadline: 20 * time.Second})
	if err != nil {
		t.Fatalf("Error creating server: %v", err)
	}
	s.Start()
	defer s.Shutdown()
	if !s.ReadyForConnections(3 * time.Second) {
		t.Fatal("Server not ready")
	}

	pub, err := Connect("nats://localhost:4222", InProcessServer(s))
	if err != nil {
		t.Fatalf("Error connecting publisher: %v", err)
	}
	defer pub.Close()

	c, err := s.InProcessConn()
	if err != nil {
		t.Fatalf("Error getting in-process conn: %v", err)
	}
	g := &readGate{Conn: c, held: make(chan struct{}), resume: make(chan struct{})}
	nc, err := Connect("nats://localhost:4222", InProcessServer(g), NoReconnect())
	if err != nil {
		t.Fatalf("Error connecting subscriber: %v", err)
	}
	defer nc.Close()
	defer func() {
		select {
		case <-g.resume:
		default:
			close(g.resume)
		}
	}()

	var got atomic.Int32
	sub, err := nc.Subscribe("x", func(*Msg) { got.Add(1) })
	if err != nil {
		t.Fatalf("Error subscribing: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("Error flushing: %v", err)
	}
	for range 10 {
		if err := pub.Publish("x", []byte("a")); err != nil {
			t.Fatalf("Error publishing: %v", err)
		}
	}
	if err := pub.Flush(); err != nil {
		t.Fatalf("Error flushing publisher: %v", err)
	}
	select {
	case <-g.held:
	case <-time.After(3 * time.Second):
		t.Fatal("Server messages did not arrive")
	}

	start := time.Now()
	if err := sub.Drain(); err != nil {
		t.Fatalf("Error draining: %v", err)
	}
	// Wait longer than the subscription drain flush timeout so that a drain
	// that ignores the flush error has already removed the subscription.
	for sub.IsValid() && time.Since(start) < 12*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	valid := sub.IsValid()
	close(g.resume)
	nc.Flush()
	for (sub.IsValid() || got.Load() < 10) && time.Since(start) < 20*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	if !nc.IsConnected() {
		t.Fatal("Connection was closed")
	}
	if !valid {
		t.Errorf("Subscription was removed %v after Drain while the flush had failed", time.Since(start).Round(time.Millisecond))
	}
	if n := got.Load(); n != 10 {
		t.Errorf("Handler got %d of the 10 messages sent by the server before UNSUB", n)
	}
}
