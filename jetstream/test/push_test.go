// Copyright 2025-2026 The NATS Authors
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

package test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	testservice "github.com/synadia-io/orbit.go/ntf-client"
)

func TestPushConsumerConsume(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}

	t.Run("no options", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				DeliverSubject: nats.NewInbox(),
				AckPolicy:      jetstream.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()

			publishTestMsgs(t, js)
			wg.Wait()
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			for i, msg := range msgs {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
			}
		})
	})

	t.Run("consumer already consuming", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				DeliverSubject: nats.NewInbox(),
				AckPolicy:      jetstream.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			l, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()

			_, err = c.Consume(func(msg jetstream.Msg) {})
			if !errors.Is(err, jetstream.ErrConsumerAlreadyConsuming) {
				t.Fatalf("Expected error; got none")
			}
		})
	})

	t.Run("missing heartbeats", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				DeliverSubject: nats.NewInbox(),
				AckPolicy:      jetstream.AckExplicitPolicy,
				IdleHeartbeat:  100 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errs := make(chan error, 1)
			l, err := c.Consume(func(msg jetstream.Msg) {},
				jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
					errs <- err
				}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()
			time.Sleep(300 * time.Millisecond)
			// delete consumer to simulate missing heartbeats
			if err := s.DeleteConsumer(context.Background(), c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			select {
			case <-time.After(2 * time.Second):
				t.Fatalf("Expected error; got none")
			case err := <-errs:
				if !errors.Is(err, jetstream.ErrNoHeartbeat) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrNoHeartbeat, err)
				}
			}
		})
	})

	t.Run("resubscribe", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				DeliverSubject: nats.NewInbox(),
				AckPolicy:      jetstream.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			publishTestMsgs(t, js)
			wg.Add(len(testMsgs))
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			wg.Wait()
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			cc.Stop()
			publishTestMsgs(t, js)
			wg.Add(len(testMsgs))
			time.Sleep(100 * time.Millisecond)
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}

			cc, err = c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()
			wg.Wait()
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with server restart", func(t *testing.T) {
		withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				DeliverSubject: nats.NewInbox(),
				AckPolicy:      jetstream.AckExplicitPolicy,
				IdleHeartbeat:  time.Second,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := &sync.WaitGroup{}
			wg.Add(2 * len(testMsgs))
			msgs := make([]jetstream.Msg, 0)
			publishTestMsgs(t, js)
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()
			time.Sleep(10 * time.Millisecond)
			// restart the server: stop + start the single node
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			publishTestMsgs(t, js)
			wg.Wait()
		})
	})

	t.Run("drain", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy:      jetstream.AckExplicitPolicy,
				DeliverSubject: nats.NewInbox(),
				IdleHeartbeat:  time.Second,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			wg := &sync.WaitGroup{}
			wg.Add(5)
			publishTestMsgs(t, js)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				time.Sleep(50 * time.Millisecond)
				msg.Ack()
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			cc.Drain()
			wg.Wait()
		})
	})

	t.Run("wait for closed after drain", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy:      jetstream.AckExplicitPolicy,
				DeliverSubject: nats.NewInbox(),
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msgs := make([]jetstream.Msg, 0)
			lock := sync.Mutex{}
			publishTestMsgs(t, js)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				time.Sleep(50 * time.Millisecond)
				msg.Ack()
				lock.Lock()
				msgs = append(msgs, msg)
				lock.Unlock()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			closed := cc.Closed()
			time.Sleep(100 * time.Millisecond)

			cc.Drain()

			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}

			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count after consume closed; want %d; got %d", len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("wait for closed on already closed consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy:      jetstream.AckExplicitPolicy,
				DeliverSubject: nats.NewInbox(),
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				time.Sleep(50 * time.Millisecond)
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)

			cc.Stop()

			time.Sleep(100 * time.Millisecond)

			select {
			case <-cc.Closed():
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}
		})
	})

	t.Run("empty handler", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy:      jetstream.AckExplicitPolicy,
				DeliverSubject: nats.NewInbox(),
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			_, err = c.Consume(nil)
			if !errors.Is(err, jetstream.ErrHandlerRequired) {
				t.Fatalf("Unexpected error: %v", err)
			}
		})
	})

	t.Run("stop and drain idempotent", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy:      jetstream.AckExplicitPolicy,
				DeliverSubject: nats.NewInbox(),
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {
				time.Sleep(50 * time.Millisecond)
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc.Stop()
			cc.Stop()
			cc.Drain()
			cc.Drain()
		})
	})
}

func TestPushConsumerConsume_WithQueue(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 20*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c1, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
			DeliverSubject: nats.NewInbox(),
			DeliverGroup:   "workers",
			AckPolicy:      jetstream.AckExplicitPolicy,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		c2, err := s.PushConsumer(ctx, c1.CachedInfo().Name)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		msgs := make([]jetstream.Msg, 0)
		lock := sync.Mutex{}
		wg := &sync.WaitGroup{}
		l1, err := c1.Consume(func(msg jetstream.Msg) {
			msg.Ack()
			lock.Lock()
			msgs = append(msgs, msg)
			lock.Unlock()
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer l1.Stop()
		l2, err := c2.Consume(func(msg jetstream.Msg) {
			msg.Ack()
			lock.Lock()
			msgs = append(msgs, msg)
			lock.Unlock()
			wg.Done()
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer l2.Stop()

		testSubject := "FOO.123"
		testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
		wg.Add(len(testMsgs))
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}

		wg.Wait()
		if len(msgs) != len(testMsgs) {
			t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
		}
	})
}

func TestPushConsumerErrHandlerStopNoDeadlock(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 10*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
			DeliverSubject: nats.NewInbox(),
			IdleHeartbeat:  100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		errCh := make(chan error, 1)
		cc, err := c.Consume(
			func(jetstream.Msg) {},
			jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
				if errors.Is(err, jetstream.ErrNoHeartbeat) {
					consumeCtx.Stop()
					select {
					case errCh <- err:
					default:
					}
				}
			}),
		)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer cc.Stop()

		if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
			t.Fatalf("Unexpected error deleting consumer: %v", err)
		}

		select {
		case got := <-errCh:
			if !errors.Is(got, jetstream.ErrNoHeartbeat) {
				t.Fatalf("Expected ErrNoHeartbeat, got %v", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Timed out waiting for ErrNoHeartbeat in ConsumeErrHandler")
		}

		select {
		case <-cc.Closed():
		case <-time.After(5 * time.Second):
			t.Fatal("Timed out waiting for ConsumeContext.Closed() after Stop() in ErrHandler")
		}
	})
}

func TestPushConsumerMessageWithStatusHeader(t *testing.T) {
	// A stream message may have its own "Status" header. It must be
	// delivered, not taken for a status message from the server.
	for _, test := range []struct {
		name        string
		data        []byte
		headersOnly bool
	}{
		{"with payload", []byte("order 1"), false},
		{"no payload", nil, false},
		{"headers only", []byte("order 1"), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
				ctx := newTesterCtx(t, 10*time.Second)
				s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msg := nats.NewMsg("FOO")
				msg.Header.Set("Status", "active")
				msg.Data = test.data
				if _, err := js.PublishMsg(ctx, msg); err != nil {
					t.Fatalf("Unexpected error during publish: %v", err)
				}
				c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
					DeliverSubject: nats.NewInbox(),
					AckPolicy:      jetstream.AckExplicitPolicy,
					HeadersOnly:    test.headersOnly,
				})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				msgs := make(chan jetstream.Msg, 1)
				cc, err := c.Consume(func(msg jetstream.Msg) {
					msgs <- msg
				})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				defer cc.Stop()

				select {
				case msg := <-msgs:
					if status := msg.Headers().Get("Status"); status != "active" {
						t.Fatalf("Expected Status header %q; got %q", "active", status)
					}
					if err := msg.Ack(); err != nil {
						t.Fatalf("Unexpected error on ack: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Timed out waiting for the message")
				}
			})
		})
	}
}

func TestPushConsumerFlowControlStalled(t *testing.T) {
	// If a flow control request is not answered, e.g. because the consumer
	// was stopped with the request still in its buffer, the server stops
	// delivering and puts the reply subject in the "Nats-Consumer-Stalled"
	// header of idle heartbeats. The next Consume must reply to it.
	withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 20*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		const numMsgs = 64
		payload := make([]byte, 64*1024)
		for range numMsgs {
			if _, err := js.Publish(ctx, "FOO", payload); err != nil {
				t.Fatalf("Unexpected error during publish: %v", err)
			}
		}
		c, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
			Durable:        "cons",
			DeliverSubject: nats.NewInbox(),
			AckPolicy:      jetstream.AckNonePolicy,
			FlowControl:    true,
			IdleHeartbeat:  200 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		// Block the handler until the server has sent a flow control request,
		// then stop, so that the request is never answered.
		fcRequest := make(chan struct{})
		var once sync.Once
		sub, err := nc.Subscribe(c.CachedInfo().Config.DeliverSubject, func(msg *nats.Msg) {
			if msg.Header.Get("Description") == "FlowControl Request" {
				once.Do(func() { close(fcRequest) })
			}
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		stopped := make(chan struct{})
		cc, err := c.Consume(func(jetstream.Msg) { <-stopped })
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		select {
		case <-fcRequest:
		case <-time.After(5 * time.Second):
			t.Fatal("Timed out waiting for a flow control request")
		}
		cc.Stop()
		close(stopped)
		if err := sub.Unsubscribe(); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		c, err = s.PushConsumer(ctx, "cons")
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		done := make(chan struct{})
		cc, err = c.Consume(func(msg jetstream.Msg) {
			if meta, err := msg.Metadata(); err == nil && meta.Sequence.Stream == numMsgs {
				close(done)
			}
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer cc.Stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Timed out waiting for the last message")
		}
	})
}
