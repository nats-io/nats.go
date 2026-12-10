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
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// startRespMapFakeServer starts a tiny in-process fake NATS server that
// answers INFO with a fixed max_payload and responds to PING with PONG.
func startRespMapFakeServer(t *testing.T, maxPayload int64) string {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("Could not listen on an ephemeral port")
	}
	t.Cleanup(func() { l.Close() })

	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		info := fmt.Sprintf("INFO {\"server_id\":\"foobar\",\"max_payload\":%d,\"headers\":true}\r\n", maxPayload)
		if _, err := conn.Write([]byte(info)); err != nil {
			return
		}
		r := bufio.NewReader(conn)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			if strings.HasPrefix(line, "PING") {
				if _, err := conn.Write([]byte("PONG\r\n")); err != nil {
					return
				}
			}
		}
	}()
	return fmt.Sprintf("nats://%s", l.Addr().String())
}

func respMapLen(nc *Conn) int {
	nc.mu.RLock()
	defer nc.mu.RUnlock()
	return len(nc.respMap)
}

// TestRespMapNoLeakOnRefusedRequest is a regression test for #2285.
// createNewRequestAndSend adds an entry to nc.respMap before publishing;
// if the publish (or the response subscription setup) fails, a request
// that never left the client must not leave its entry behind until Close.
func TestRespMapNoLeakOnRefusedRequest(t *testing.T) {
	const maxPayload = int64(1024)
	url := startRespMapFakeServer(t, maxPayload)

	nc, err := Connect(url,
		ReconnectBufSize(-1),
		MaxReconnects(-1),
		ReconnectWait(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Expected to connect, got: %v", err)
	}
	defer nc.Close()

	if got := nc.MaxPayload(); got != maxPayload {
		t.Fatalf("Expected MaxPayload %d, got: %d", maxPayload, got)
	}

	t.Run("over max payload", func(t *testing.T) {
		big := make([]byte, maxPayload+1)
		for range 20 {
			if _, err := nc.Request("foo", big, time.Second); err != ErrMaxPayload {
				t.Fatalf("Expected ErrMaxPayload, got: %v", err)
			}
		}
		if got := respMapLen(nc); got != 0 {
			t.Fatalf("Expected no respMap entries after refused requests, got: %d", got)
		}
	})

	t.Run("request with context over max payload", func(t *testing.T) {
		ctx := context.Background()
		big := make([]byte, maxPayload+1)
		for range 20 {
			if _, err := nc.RequestWithContext(ctx, "foo", big); err != ErrMaxPayload {
				t.Fatalf("Expected ErrMaxPayload, got: %v", err)
			}
		}
		if got := respMapLen(nc); got != 0 {
			t.Fatalf("Expected no respMap entries after refused requests, got: %d", got)
		}
	})

	t.Run("reconnect buffer exceeded", func(t *testing.T) {
		// Simulate the reconnecting state: pending writer at cap (-1).
		nc.mu.Lock()
		nc.bw.switchToPending()
		nc.mu.Unlock()
		defer func() {
			nc.mu.Lock()
			nc.bw.doneWithPending()
			nc.mu.Unlock()
		}()

		for range 20 {
			if _, err := nc.Request("foo", []byte("x"), time.Second); err != ErrReconnectBufExceeded {
				t.Fatalf("Expected ErrReconnectBufExceeded, got: %v", err)
			}
		}
		if got := respMapLen(nc); got != 0 {
			t.Fatalf("Expected no respMap entries after refused requests, got: %d", got)
		}
	})

	t.Run("subscribe failure", func(t *testing.T) {
		// Force the initial respMux subscription to fail: subscribeLocked
		// rejects subjects with empty tokens. A fresh Conn state is
		// required because respMux is already set on nc above.
		nc2 := &Conn{
			Opts:    GetDefaultOptions(),
			info:    ServerInfo{MaxPayload: maxPayload},
			status:  CONNECTED,
			subs:    make(map[int64]*Subscription),
			respMap: make(map[string]chan *Msg),
		}
		nc2.initNewResp()
		nc2.respSubPrefix = "_INBOX.bad..subject."
		nc2.respSubLen = len(nc2.respSubPrefix)
		nc2.respSub = nc2.respSubPrefix + "*"
		nc2.newReaderWriter()

		_, _, err := nc2.createNewRequestAndSend("foo", nil, []byte("x"))
		if err == nil {
			t.Fatal("Expected error from createNewRequestAndSend, got none")
		}
		if got := respMapLen(nc2); got != 0 {
			t.Fatalf("Expected no respMap entries after subscribe failure, got: %d", got)
		}
	})
}
