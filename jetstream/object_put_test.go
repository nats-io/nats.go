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

package jetstream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type mockPurgeStream struct {
	Stream
	getLastMsgFn func(ctx context.Context, subject string) (*RawStreamMsg, error)
	purgeErr     error
	purgedSubj   string
}

func (m *mockPurgeStream) GetLastMsgForSubject(ctx context.Context, subject string) (*RawStreamMsg, error) {
	return m.getLastMsgFn(ctx, subject)
}

func (m *mockPurgeStream) Purge(_ context.Context, opts ...StreamPurgeOpt) error {
	var o StreamPurgeRequest
	for _, opt := range opts {
		if opt != nil {
			if err := opt(&o); err != nil {
				return err
			}
		}
	}
	m.purgedSubj = o.Subject
	return m.purgeErr
}

// startMockPubAckServer serves minimal NATS protocol for JetStream async PubAck replies.
func startMockPubAckServer(t *testing.T, replyFor func(subj string) string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = conn.Write([]byte(`INFO {"server_id":"mock","version":"2.15.0","max_payload":1048576,"headers":true}` + "\r\n"))
				r := bufio.NewReader(conn)
				var replySID string
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					line = strings.TrimRight(line, "\r\n")
					fields := strings.Fields(line)
					if len(fields) == 0 {
						continue
					}
					switch fields[0] {
					case "PING":
						_, _ = conn.Write([]byte("PONG\r\n"))
					case "SUB":
						if len(fields) >= 3 && strings.Contains(fields[1], "_INBOX.") {
							replySID = fields[len(fields)-1]
						}
					case "HPUB", "PUB":
						nbytes, _ := strconv.Atoi(fields[len(fields)-1])
						buf := make([]byte, nbytes+2)
						if _, err := io.ReadFull(r, buf); err != nil {
							return
						}
						// PUB <subj> [<reply>] <bytes> ; HPUB <subj> [<reply>] <hdr> <total>
						hasReply := (fields[0] == "PUB" && len(fields) == 4) || (fields[0] == "HPUB" && len(fields) == 5)
						if hasReply && replySID != "" {
							payload := replyFor(fields[1])
							msg := fmt.Sprintf("MSG %s %s %d\r\n%s\r\n", fields[2], replySID, len(payload), payload)
							_, _ = conn.Write([]byte(msg))
						}
					}
				}
			}(c)
		}
	}()
	return "nats://" + ln.Addr().String()
}

func TestObjectPutPurgeErrors(t *testing.T) {
	purgeErr := errors.New("purge permission denied")

	t.Run("final previous-chunk purge failure returns info and error", func(t *testing.T) {
		url := startMockPubAckServer(t, func(_ string) string {
			return `{"stream":"OBJ_B","seq":1}`
		})
		nc, err := nats.Connect(url)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer nc.Close()

		js, err := New(nc)
		if err != nil {
			t.Fatalf("jetstream.New: %v", err)
		}
		prevBytes, _ := json.Marshal(&ObjectInfo{
			Bucket:     "B",
			NUID:       "OLDNUID",
			ObjectMeta: ObjectMeta{Name: "a"},
		})
		ms := &mockPurgeStream{
			getLastMsgFn: func(_ context.Context, _ string) (*RawStreamMsg, error) {
				return &RawStreamMsg{Data: prevBytes}, nil
			},
			purgeErr: purgeErr,
		}
		store := &obs{name: "B", streamName: "OBJ_B", stream: ms, js: js.(*jetStream)}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		info, putErr := store.PutBytes(ctx, "a", []byte("hello"))
		if info == nil || info.Name != "a" {
			t.Fatalf("expected non-nil info for saved object, got %v", info)
		}
		if !errors.Is(putErr, purgeErr) {
			t.Fatalf("expected error wrapping %v, got %v", purgeErr, putErr)
		}
		if ms.purgedSubj != "$O.B.C.OLDNUID" {
			t.Fatalf("expected purge on old NUID chunks, got %q", ms.purgedSubj)
		}
	})

	t.Run("purgePartial failure is joined with put error", func(t *testing.T) {
		url := startMockPubAckServer(t, func(subj string) string {
			if strings.HasPrefix(subj, "$O.B.M.") {
				return `{"error":{"code":500,"err_code":10003,"description":"stream limit"}}`
			}
			return `{"stream":"OBJ_B","seq":1}`
		})
		nc, err := nats.Connect(url)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer nc.Close()

		js, err := New(nc)
		if err != nil {
			t.Fatalf("jetstream.New: %v", err)
		}
		ms := &mockPurgeStream{
			getLastMsgFn: func(_ context.Context, _ string) (*RawStreamMsg, error) {
				return nil, ErrMsgNotFound
			},
			purgeErr: purgeErr,
		}
		store := &obs{name: "B", streamName: "OBJ_B", stream: ms, js: js.(*jetStream)}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		info, putErr := store.Put(ctx, ObjectMeta{Name: "a"}, bytes.NewReader([]byte("chunkdata")))
		if info != nil {
			t.Fatalf("expected nil info on failed Put, got %v", info)
		}
		if !errors.Is(putErr, purgeErr) {
			t.Fatalf("expected joined error wrapping %v, got %v", purgeErr, putErr)
		}
		if !strings.Contains(putErr.Error(), "stream limit") {
			t.Fatalf("expected original put error in joined error, got %v", putErr)
		}
	})
}
