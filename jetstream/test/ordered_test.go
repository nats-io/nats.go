// Copyright 2022-2026 The NATS Authors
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
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	testservice "github.com/synadia-io/orbit.go/ntf-client"
)

func TestOrderedConsumerConsume(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			wg.Wait()

			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()

			l.Stop()
		})
	})

	t.Run("reset consumer before receiving any messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := &sync.WaitGroup{}
			l, err := c.Consume(func(msg jetstream.Msg) {
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(500 * time.Millisecond)

			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()

			l.Stop()
		})
	})

	t.Run("with custom start seq", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 3})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs) - 2)
			l, err := c.Consume(func(msg jetstream.Msg) {
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()

			wg.Wait()

			time.Sleep(500 * time.Millisecond)
			// now delete consumer again and publish some more messages, all should be received normally
			info, err := c.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if err := s.DeleteConsumer(ctx, info.Config.Name); err != nil {
				t.Fatal(err)
			}
			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()
		})
	})

	t.Run("base usage, server shutdown", func(t *testing.T) {
		withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			errs := make(chan error)
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
				if errors.Is(err, jetstream.ErrConsumerNotFound) {
					errs <- err
				}
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			wg.Wait()

			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()

			l.Stop()
		})
	})

	t.Run("base usage, consumer does not exist", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Config.Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errs := make(chan error)
			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
				errs <- err
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			select {
			case err := <-errs:
				if !errors.Is(err, nats.ErrNoResponders) {
					t.Fatalf("Expected error: %v; got: %v", nats.ErrNoResponders, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timeout waiting for error")
			}
			wg.Wait()

			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()
			l.Stop()
		})
	})

	t.Run("consumer used as fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			for range msgs.Messages() {
			}
			if _, err := c.Consume(func(msg jetstream.Msg) {}); !errors.Is(err, jetstream.ErrOrderConsumerUsedAsFetch) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrOrderConsumerUsedAsFetch, err)
			}
		})
	})

	t.Run("error running concurrent consume requests", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			cc, err := c.Consume(func(msg jetstream.Msg) {})
			defer cc.Stop()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if _, err := c.Consume(func(msg jetstream.Msg) {}); !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrOrderedConsumerConcurrentRequests, err)
			}
		})
	})

	t.Run("with auto unsubscribe", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(50)
			_, err = c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				msg.Ack()
				wg.Done()
			}, jetstream.StopAfter(50), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg.Wait()
			time.Sleep(10 * time.Millisecond)
			ci, err := c.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if ci.NumPending != 50 {
				t.Fatalf("Unexpected number of pending messages; want 50; got %d", ci.NumPending)
			}
			if ci.NumAckPending != 0 {
				t.Fatalf("Unexpected number of ack pending messages; want 0; got %d", ci.NumAckPending)
			}
			if ci.NumWaiting != 0 {
				t.Fatalf("Unexpected number of waiting pull requests; want 0; got %d", ci.NumWaiting)
			}
			time.Sleep(10 * time.Millisecond)
		})
	})

	t.Run("with auto unsubscribe and consumer reset", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(100)
			_, err = c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				msg.Ack()
				wg.Done()
			}, jetstream.StopAfter(150), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			wg.Wait()
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			wg.Add(50)
			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			wg.Wait()

			time.Sleep(10 * time.Millisecond)
			ci, err := c.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if ci.NumPending != 50 {
				t.Fatalf("Unexpected number of pending messages; want 50; got %d", ci.NumPending)
			}
			if ci.NumAckPending != 0 {
				t.Fatalf("Unexpected number of ack pending messages; want 0; got %d", ci.NumAckPending)
			}
			if ci.NumWaiting != 0 {
				t.Fatalf("Unexpected number of waiting pull requests; want 0; got %d", ci.NumWaiting)
			}
			time.Sleep(10 * time.Millisecond)
		})
	})

	t.Run("drain mode", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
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

	t.Run("stop consume during reset", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 10 {
				c, err := s.OrderedConsumer(context.Background(), jetstream.OrderedConsumerConfig{})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				cc, err := c.Consume(func(msg jetstream.Msg) {
					msg.Ack()
				})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				if err := s.DeleteConsumer(context.Background(), c.CachedInfo().Name); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				cc.Stop()
				time.Sleep(50 * time.Millisecond)
			}
		})
	})

	t.Run("wait for closed after drain", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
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
			if err := s.DeleteConsumer(context.Background(), c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)

			// wait for the consumer to be recreated before calling drain
			for range 5 {
				_, err = c.Info(ctx)
				if err != nil {
					if errors.Is(err, jetstream.ErrConsumerNotFound) {
						time.Sleep(100 * time.Millisecond)
						continue
					}
					t.Fatalf("Unexpected error: %v", err)
				}
				break
			}

			cc.Drain()

			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}

			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Unexpected received message count after consume closed; want %d; got %d", 2*len(testMsgs), len(msgs))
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
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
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
			time.Sleep(100 * time.Millisecond)
			if err := s.DeleteConsumer(context.Background(), c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			cc.Stop()

			time.Sleep(100 * time.Millisecond)

			select {
			case <-cc.Closed():
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}
		})
	})

	t.Run("with auto unsubscribe, stop after limit is reached", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			var received atomic.Int32
			cc, err := c.Consume(func(msg jetstream.Msg) {
				received.Add(1)
			}, jetstream.StopAfter(3))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			select {
			case <-cc.Closed():
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}
			// Stopping a consume which already stopped itself after
			// reaching the limit is a no-op.
			cc.Stop()
			cc.Drain()
			if received.Load() != 3 {
				t.Fatalf("Unexpected received message count; want %d; got %d", 3, received.Load())
			}
		})
	})

	t.Run("with auto unsubscribe and sequence mismatch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 20 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			// messages the ordered consumer discards to reset on the
			// sequence mismatch must not count towards StopAfter
			fetchOneFromOrderedConsumer(t, js, "foo", c.CachedInfo().Name)
			var received atomic.Int32
			cc, err := c.Consume(func(msg jetstream.Msg) {
				received.Add(1)
			}, jetstream.StopAfter(10))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			select {
			case <-cc.Closed():
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed; received %d", received.Load())
			}
			if received.Load() != 10 {
				t.Fatalf("Unexpected received message count; want %d; got %d", 10, received.Load())
			}
		})
	})
}

func TestOrderedConsumerConsumeResetWait(t *testing.T) {
	t.Run("unreachable consumer is reset with backoff", func(t *testing.T) {
		// B can create and delete any consumer on stream S of account A, but
		// pull only from a consumer named "fixed", so every pull of an ordered
		// consumer created from B gets a 503.
		accounts := `accounts: {
	A: {
		jetstream: enabled
		users: [ {user: a, password: a} ]
		exports: [
			{ service: "$JS.API.STREAM.INFO.S" }
			{ service: "$JS.API.CONSUMER.CREATE.S.>" }
			{ service: "$JS.API.CONSUMER.DELETE.S.>" }
			{ service: "$JS.API.CONSUMER.INFO.S.>" }
			{ service: "$JS.API.CONSUMER.MSG.NEXT.S.fixed" }
		]
	},
	B: {
		users: [ {user: b, password: b} ]
		imports: [
			{ service: { account: A, subject: "$JS.API.STREAM.INFO.S" }, to: "A.API.STREAM.INFO.S" }
			{ service: { account: A, subject: "$JS.API.CONSUMER.CREATE.S.>" }, to: "A.API.CONSUMER.CREATE.S.>" }
			{ service: { account: A, subject: "$JS.API.CONSUMER.DELETE.S.>" }, to: "A.API.CONSUMER.DELETE.S.>" }
			{ service: { account: A, subject: "$JS.API.CONSUMER.INFO.S.>" }, to: "A.API.CONSUMER.INFO.S.>" }
			{ service: { account: A, subject: "$JS.API.CONSUMER.MSG.NEXT.S.fixed" }, to: "A.API.CONSUMER.MSG.NEXT.S.fixed" }
		]
	},
}`
		inst := newTester(t).CreateServer(t, true,
			testservice.WithAccounts(accounts),
			testservice.WithAuthorization("no_auth_user: b"),
			testservice.WithSystemAccount(noSystemAccountBody()),
		)
		t.Cleanup(func() { inst.Destroy(t) })

		ncA := dialInstance(t, inst, nats.UserInfo("a", "a"))
		ctx := newTesterCtx(t, 10*time.Second)
		if _, err := newJetStream(t, ncA).CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s.>"}}); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		var creates, deletes atomic.Int64
		count := func(subject string, n *atomic.Int64) {
			if _, err := ncA.Subscribe(subject, func(*nats.Msg) { n.Add(1) }); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}
		count("$JS.API.CONSUMER.CREATE.>", &creates)
		count("$JS.API.CONSUMER.DELETE.>", &deletes)
		if err := ncA.Flush(); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		jsB, err := jetstream.NewWithAPIPrefix(dialInstance(t, inst), "A.API")
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := jsB.OrderedConsumer(ctx, "S", jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		cc, err := c.Consume(func(jetstream.Msg) {})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		// Creates at about 0s and 1s, then a wait until about 3s.
		time.Sleep(2 * time.Second)
		if n := creates.Load(); n < 2 || n > 3 {
			t.Fatalf("Unexpected number of consumer creates in 2s; want 2 or 3; got %d", n)
		}

		start := time.Now()
		cc.Stop()
		select {
		case <-cc.Closed():
		case <-time.After(5 * time.Second):
			t.Fatal("Timeout waiting for consume to be closed")
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Stop took %v", elapsed)
		}
		// A reset after Stop would delete the old consumer.
		before := creates.Load() + deletes.Load()
		time.Sleep(1500 * time.Millisecond)
		if after := creates.Load() + deletes.Load(); after != before {
			t.Fatalf("Unexpected consumer creates or deletes after Stop; want %d; got %d", before, after)
		}
	})

	t.Run("stop after reached during wait", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 30*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			errs := make(chan error, 10)
			cc, err := c.Consume(func(jetstream.Msg) {
				// Still running when the wait ends.
				time.Sleep(2 * time.Second)
			}, jetstream.StopAfter(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
				select {
				case errs <- err:
				default:
				}
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()
			// A reconnect before the first heartbeat starts a wait, and the
			// old consumer delivers the last message during it.
			time.Sleep(200 * time.Millisecond)
			if err := nc.ForceReconnect(); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(200 * time.Millisecond)
			if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error during publish: %v", err)
			}
			select {
			case <-cc.Closed():
			case <-time.After(10 * time.Second):
				t.Fatal("Timeout waiting for consume to be closed")
			}
			select {
			case err := <-errs:
				t.Fatalf("Unexpected error: %v", err)
			default:
			}
			info, err := s.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if info.State.Consumers != 1 {
				t.Fatalf("Unexpected number of consumers; want 1; got %d", info.State.Consumers)
			}
		})
	})

	t.Run("reached consumer is reset at once", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(jetstream.Msg) {}, jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()
			// On an idle stream only the heartbeats show that the consumer
			// was reached, as no status arrives on a reconnect.
			time.Sleep(1500 * time.Millisecond)

			name := c.CachedInfo().Name
			start := time.Now()
			if err := nc.ForceReconnect(); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for c.CachedInfo().Name == name {
				if time.Since(start) > 5*time.Second {
					t.Fatal("Timeout waiting for consumer reset")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if elapsed := time.Since(start); elapsed > 750*time.Millisecond {
				t.Fatalf("Consumer reset took %v", elapsed)
			}
		})
	})
}

func TestOrderedConsumerStopDuringReset(t *testing.T) {
	// The server reports a deleted consumer only to pull requests it has.
	waitForPull := func(t *testing.T, c jetstream.Consumer) {
		t.Helper()
		ctx := newTesterCtx(t, 5*time.Second)
		checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
			info, err := c.Info(ctx)
			if err != nil {
				return err
			}
			if info.NumWaiting == 0 {
				return errors.New("no pull request on the server")
			}
			return nil
		})
	}
	// The consumer cannot be created again once the stream is deleted, so the
	// reset is retried after about 1s and then waits for 2s.
	failReset := func(t *testing.T, nc *nats.Conn, js jetstream.JetStream, c jetstream.Consumer) {
		t.Helper()
		waitForPull(t, c)
		creates, err := nc.SubscribeSync("$JS.API.CONSUMER.CREATE.foo.>")
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if err := js.DeleteStream(newTesterCtx(t, 5*time.Second), "foo"); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		for range 2 {
			if _, err := creates.NextMsg(5 * time.Second); err != nil {
				t.Fatalf("Error waiting for consumer create: %v", err)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	checkFast := func(t *testing.T, name string, f func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			f()
		}()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("%s did not return within 500ms", name)
		}
	}
	newOrderedConsumer := func(t *testing.T, js jetstream.JetStream) jetstream.Consumer {
		t.Helper()
		ctx := newTesterCtx(t, 5*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		return c
	}

	for _, test := range []struct {
		name string
		stop func(jetstream.ConsumeContext)
	}{
		{name: "consume, stop", stop: jetstream.ConsumeContext.Stop},
		{name: "consume, drain", stop: jetstream.ConsumeContext.Drain},
	} {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
				c := newOrderedConsumer(t, js)
				cc, err := c.Consume(func(jetstream.Msg) {})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				failReset(t, nc, js, c)

				checkFast(t, "CachedInfo", func() { c.CachedInfo() })
				checkFast(t, "Stopping", func() { test.stop(cc) })
				checkFast(t, "Closing", func() { <-cc.Closed() })
			})
		})
	}

	for _, test := range []struct {
		name string
		stop func(jetstream.MessagesContext)
	}{
		{name: "messages, stop", stop: jetstream.MessagesContext.Stop},
		{name: "messages, drain", stop: jetstream.MessagesContext.Drain},
	} {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
				c := newOrderedConsumer(t, js)
				it, err := c.Messages()
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				nextErr := make(chan error, 1)
				go func() {
					_, err := it.Next()
					nextErr <- err
				}()
				failReset(t, nc, js, c)

				checkFast(t, "Stopping", func() { test.stop(it) })
				checkFast(t, "Next", func() { err = <-nextErr })
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					t.Fatalf("Unexpected error; want %v; got %v", jetstream.ErrMsgIteratorClosed, err)
				}
			})
		})
	}

	t.Run("messages, stop before the new consumer is returned", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			// Pass API requests on to the server, holding back the reply to the
			// consumer create of the reset.
			var hold atomic.Bool
			held := make(chan struct{})
			release := make(chan struct{})
			if _, err := nc.Subscribe("SLOW.API.>", func(m *nats.Msg) {
				subject := "$JS" + strings.TrimPrefix(m.Subject, "SLOW")
				if !strings.HasPrefix(m.Subject, "SLOW.API.CONSUMER.CREATE.") || !hold.CompareAndSwap(true, false) {
					if err := nc.PublishRequest(subject, m.Reply, m.Data); err != nil {
						t.Errorf("Unexpected error: %v", err)
					}
					return
				}
				go func() {
					resp, err := nc.Request(subject, m.Data, 5*time.Second)
					if err != nil {
						t.Errorf("Unexpected error: %v", err)
						return
					}
					close(held)
					<-release
					if err := m.Respond(resp.Data); err != nil {
						t.Errorf("Unexpected error: %v", err)
					}
				}()
			}); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			slowJS, err := jetstream.NewWithAPIPrefix(nc, "SLOW.API")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c := newOrderedConsumer(t, slowJS)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			nextErr := make(chan error, 1)
			go func() {
				_, err := it.Next()
				nextErr <- err
			}()
			waitForPull(t, c)
			hold.Store(true)
			if err := js.DeleteConsumer(newTesterCtx(t, 5*time.Second), "foo", c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			select {
			case <-held:
			case <-time.After(5 * time.Second):
				t.Fatal("Timeout waiting for consumer reset")
			}

			checkFast(t, "Stopping", it.Stop)
			close(release)
			checkFast(t, "Next", func() { err = <-nextErr })
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Unexpected error; want %v; got %v", jetstream.ErrMsgIteratorClosed, err)
			}
		})
	})
}

func TestOrderedConsumerMessages(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("base usage, server restart", func(t *testing.T) {
		withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("base usage, missing heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.PullHeartbeat(1 * time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			publishTestMsgs(t, js)
			for range 5 {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				msgs = append(msgs, msg)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with auto unsubscribe", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Minute)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "test", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.StopAfter(50), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 50 {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				if err := msg.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msgs = append(msgs, msg)

			}
			if _, err := it.Next(); err != jetstream.ErrMsgIteratorClosed {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}
			if len(msgs) != 50 {
				t.Fatalf("Unexpected received message count; want %d; got %d", 50, len(msgs))
			}
			ci, err := c.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if ci.NumPending != 50 {
				t.Fatalf("Unexpected number of pending messages; want 50; got %d", ci.NumPending)
			}
			if ci.NumAckPending != 0 {
				t.Fatalf("Unexpected number of ack pending messages; want 0; got %d", ci.NumAckPending)
			}
			if ci.NumWaiting != 0 {
				t.Fatalf("Unexpected number of waiting pull requests; want 0; got %d", ci.NumWaiting)
			}
		})
	})

	t.Run("with auto unsubscribe and consumer reset", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Minute)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "test", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.StopAfter(150), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 100 {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				if err := msg.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msgs = append(msgs, msg)
			}
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 100 {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			for range 50 {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				if err := msg.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msgs = append(msgs, msg)
			}
			if _, err := it.Next(); err != jetstream.ErrMsgIteratorClosed {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}
			if len(msgs) != 150 {
				t.Fatalf("Unexpected received message count; want %d; got %d", 150, len(msgs))
			}
			ci, err := c.Info(ctx)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if ci.NumPending != 50 {
				t.Fatalf("Unexpected number of pending messages; want 50; got %d", ci.NumPending)
			}
			if ci.NumAckPending != 0 {
				t.Fatalf("Unexpected number of ack pending messages; want 0; got %d", ci.NumAckPending)
			}
			if ci.NumWaiting != 0 {
				t.Fatalf("Unexpected number of waiting pull requests; want 0; got %d", ci.NumWaiting)
			}
		})
	})

	t.Run("consumer used as fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			for range msgs.Messages() {
			}
			if _, err := c.Messages(); !errors.Is(err, jetstream.ErrOrderConsumerUsedAsFetch) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrOrderConsumerUsedAsFetch, err)
			}
		})
	})

	t.Run("error running concurrent consume requests", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			cc, err := c.Messages()
			defer cc.Stop()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if _, err := c.Messages(); !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrOrderedConsumerConcurrentRequests, err)
			}
		})
	})

	t.Run("drain mode", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			go func() {
				time.Sleep(100 * time.Millisecond)
				it.Drain()
			}()
			for range len(testMsgs) {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error fetching next message: %s", err)
				}
				time.Sleep(50 * time.Millisecond)
				msg.Ack()
				msgs = append(msgs, msg)
			}
			_, err = it.Next()
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}

			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count after drain; want %d; got %d", len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with auto unsubscribe and sequence mismatch, stop", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			name := c.CachedInfo().Name
			fetchOneFromOrderedConsumer(t, js, "foo", name)
			it, err := c.Messages(jetstream.StopAfter(100))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range len(testMsgs) {
				if _, err := it.Next(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}
			if c.CachedInfo().Name == name {
				t.Fatalf("Expected consumer to be reset")
			}
			stopped := make(chan struct{})
			go func() {
				it.Stop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for Stop to return")
			}
		})
	})

	t.Run("with auto unsubscribe and server restart", func(t *testing.T) {
		withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 30*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			it, err := c.Messages(jetstream.StopAfter(10))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()
			received := 0
			for range 3 {
				if _, err := it.Next(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				received++
			}
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			for range 4 {
				publishTestMsgs(t, js)
			}
			for {
				_, err := it.Next(jetstream.NextMaxWait(5 * time.Second))
				if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					break
				}
				if err != nil {
					t.Fatalf("Unexpected error after %d messages: %v", received, err)
				}
				received++
			}
			if received != 10 {
				t.Fatalf("Unexpected received message count; want %d; got %d", 10, received)
			}
		})
	})
}

func TestOrderedConsumerFetch(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)

			publishTestMsgs(t, js)
			res, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			publishTestMsgs(t, js)
			res, err = c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with custom deliver policy", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msgs := make([]jetstream.Msg, 0)

			for range 5 {
				if _, err := js.Publish(context.Background(), "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			for range 5 {
				if _, err := js.Publish(context.Background(), "FOO.B", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
				DeliverPolicy: jetstream.DeliverLastPerSubjectPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			res, err := c.Fetch(int(c.CachedInfo().NumPending), jetstream.FetchMaxWait(1*time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}

			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			if len(msgs) != 2 {
				t.Fatalf("Expected %d messages; got: %d", 2, len(msgs))
			}
			expectedSubjects := []string{"FOO.A", "FOO.B"}

			for i := range msgs {
				if msgs[i].Subject() != expectedSubjects[i] {
					t.Fatalf("Expected subject: %s; got: %s", expectedSubjects[i], msgs[i].Subject())
				}
			}
		})
	})

	t.Run("consumer used as consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			cc.Stop()

			_, err = c.Fetch(5)
			if !errors.Is(err, jetstream.ErrOrderConsumerUsedAsConsume) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderConsumerUsedAsConsume, err)
			}
		})
	})

	t.Run("concurrent fetch requests", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			res, err := c.Fetch(1, jetstream.FetchMaxWait(100*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			_, err = c.Fetch(1)
			if !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderedConsumerConcurrentRequests, err)
			}
			for msg := range res.Messages() {
				msg.Ack()
			}

			errs := make(chan error, 1)
			go func() {
				_, err := c.Fetch(1, jetstream.FetchMaxWait(100*time.Millisecond))
				errs <- err
			}()
			select {
			case err := <-errs:
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Fetch blocked after a concurrent request was rejected")
			}
		})
	})

	t.Run("concurrent fetch requests from multiple goroutines", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var wg sync.WaitGroup
			var started atomic.Int32
			start := make(chan struct{})
			for range 10 {
				wg.Go(func() {
					<-start
					_, err := c.Fetch(1, jetstream.FetchMaxWait(time.Second))
					if err == nil {
						started.Add(1)
					} else if !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
						t.Errorf("Unexpected error: %s", err)
					}
				})
			}
			close(start)
			wg.Wait()
			if n := started.Load(); n != 1 {
				t.Fatalf("Expected exactly one fetch to start; got: %d", n)
			}
		})
	})
	t.Run("byte limit reached first", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 5; i++ {
				if _, err := js.Publish(ctx, testSubject, make([]byte, 1000)); err != nil {
					t.Fatal(err)
				}
			}
			msgs, err := c.Fetch(5, jetstream.FetchMaxBytes(2500), jetstream.FetchMaxWait(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			var got int
			for range msgs.Messages() {
				got++
			}
			if msgs.Error() != nil {
				t.Fatal(msgs.Error())
			}
			if got != 2 {
				t.Fatalf("Expected %d messages; got: %d", 2, got)
			}
		})
	})
}

func TestOrderedConsumerFetchBytes(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)

			publishTestMsgs(t, js)
			res, err := c.FetchBytes(500, jetstream.FetchMaxWait(100*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			publishTestMsgs(t, js)
			res, err = c.Fetch(500, jetstream.FetchMaxWait(100*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("consumer used as consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			cc.Stop()

			_, err = c.FetchBytes(500)
			if !errors.Is(err, jetstream.ErrOrderConsumerUsedAsConsume) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderConsumerUsedAsConsume, err)
			}
		})
	})

	t.Run("concurrent fetch requests", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			res, err := c.FetchBytes(500, jetstream.FetchMaxWait(100*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			_, err = c.FetchBytes(500)
			if !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderedConsumerConcurrentRequests, err)
			}
			for msg := range res.Messages() {
				msg.Ack()
			}

			errs := make(chan error, 1)
			go func() {
				_, err := c.FetchBytes(500, jetstream.FetchMaxWait(100*time.Millisecond))
				errs <- err
			}()
			select {
			case err := <-errs:
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("FetchBytes blocked after a concurrent request was rejected")
			}
		})
	})
}

func TestOrderedConsumerNext(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			_, err = c.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			_, err = c.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
		})
	})

	t.Run("consumer used as consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			cc.Stop()

			_, err = c.Next()
			if !errors.Is(err, jetstream.ErrOrderConsumerUsedAsConsume) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderConsumerUsedAsConsume, err)
			}
		})
	})

	t.Run("preserve sequence after fetch error", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
			msg, err := c.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			meta, err := msg.Metadata()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if meta.Sequence.Stream != 1 {
				t.Fatalf("Expected sequence: %d; got: %d", 1, meta.Sequence.Stream)
			}

			// get next message, it should time out (no more messages on stream)
			_, err = c.Next(jetstream.FetchMaxWait(100 * time.Millisecond))
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected error: %s; got: %s", nats.ErrTimeout, err)
			}

			if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}

			// get next message, it should have stream sequence 2
			msg, err = c.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			meta, err = msg.Metadata()
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if meta.Sequence.Stream != 2 {
				t.Fatalf("Expected sequence: %d; got: %d", 2, meta.Sequence.Stream)
			}
		})
	})
	t.Run("with invalid max bytes option", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Next(jetstream.FetchMaxBytes(1000)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})
}

func TestOrderedConsumerFetchNoWait(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("base usage, delete consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)

			publishTestMsgs(t, js)
			res, err := c.FetchNoWait(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			name := c.CachedInfo().Name
			if err := s.DeleteConsumer(ctx, name); err != nil {
				t.Fatal(err)
			}
			publishTestMsgs(t, js)
			res, err = c.FetchNoWait(5)
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}

			for msg := range res.Messages() {
				msgs = append(msgs, msg)
			}
			if res.Error() != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", 2*len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("continue from previous fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 3 {
				publishTestMsgs(t, js)
			}

			fetches := []func() (jetstream.MessageBatch, error){
				func() (jetstream.MessageBatch, error) { return c.FetchNoWait(5) },
				func() (jetstream.MessageBatch, error) { return c.Fetch(5) },
				func() (jetstream.MessageBatch, error) { return c.FetchNoWait(5) },
			}
			var seq uint64
			for _, fetch := range fetches {
				res, err := fetch()
				if err != nil {
					t.Fatalf("Unexpected error: %s", err)
				}
				for msg := range res.Messages() {
					meta, err := msg.Metadata()
					if err != nil {
						t.Fatalf("Unexpected error: %s", err)
					}
					seq++
					if meta.Sequence.Stream != seq {
						t.Fatalf("Expected stream sequence %d; got: %d", seq, meta.Sequence.Stream)
					}
				}
				if res.Error() != nil {
					t.Fatalf("Unexpected error: %s", res.Error())
				}
			}
			if seq != 3*uint64(len(testMsgs)) {
				t.Fatalf("Expected %d messages; got: %d", 3*len(testMsgs), seq)
			}
		})
	})

	t.Run("concurrent fetch requests", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if _, err := c.Fetch(1, jetstream.FetchMaxWait(100*time.Millisecond)); err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			_, err = c.FetchNoWait(1)
			if !errors.Is(err, jetstream.ErrOrderedConsumerConcurrentRequests) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderedConsumerConcurrentRequests, err)
			}
			// The pending fetch is never read, so retry until it expires.
			checkFor(t, 2*time.Second, 50*time.Millisecond, func() error {
				_, err := c.FetchNoWait(1)
				return err
			})
		})
	})

	t.Run("consumer used as consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %s", err)
			}
			cc.Stop()

			_, err = c.FetchNoWait(5)
			if !errors.Is(err, jetstream.ErrOrderConsumerUsedAsConsume) {
				t.Fatalf("Expected error: %s; got: %s", jetstream.ErrOrderConsumerUsedAsConsume, err)
			}
		})
	})
}

func TestOrderedConsumerInfo(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 20*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := js.OrderedConsumer(ctx, "foo", jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		cc, err := c.Consume(func(msg jetstream.Msg) {})
		if err != nil {
			t.Fatalf("Unexpected error: %s", err)
		}
		defer cc.Stop()

		info, err := c.Info(ctx)
		if err != nil {
			t.Fatalf("Unexpected error: %s", err)
		}
		initialName := info.Name

		if err := s.DeleteConsumer(ctx, initialName); err != nil {
			t.Fatalf("Unexpected error: %s", err)
		}
		time.Sleep(50 * time.Millisecond)

		info, err = c.Info(ctx)
		if err != nil {
			t.Fatalf("Unexpected error: %s", err)
		}
		if info.Name == initialName {
			t.Fatalf("New consumer should be returned; got: %s", info.Name)
		}
	})
}

func TestOrderedConsumerInfoDefaultTimeout(t *testing.T) {
	withJSServerInstance(t, func(t *testing.T, nc *nats.Conn, _ jetstream.JetStream, inst *testservice.Instance) {
		js, err := jetstream.New(nc, jetstream.WithDefaultTimeout(200*time.Millisecond))
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		ctx := newTesterCtx(t, 20*time.Second)
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}}); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := js.OrderedConsumer(ctx, "foo", jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		// With the server down, the request gets no response. A context
		// without a deadline must fall back to the default timeout.
		inst.StopServer(t, inst.Servers[0])

		errs := make(chan error, 1)
		go func() {
			_, err := c.Info(context.Background())
			errs <- err
		}()
		select {
		case err := <-errs:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Expected error: %v; got: %v", context.DeadlineExceeded, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Info did not return after the default timeout")
		}
	})
}

func TestOrderedConsumerNextMaxWait(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		_, err = c.Next(jetstream.FetchMaxWait(1 * time.Second))
		if !errors.Is(err, nats.ErrTimeout) {
			t.Fatalf("Expected error: %v; got: %v", nats.ErrTimeout, err)
		}
	})
}

func TestOrderedConsumerNextOrder(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		publishFailed := make(chan error, 1)

		go func() {
			for range 1000 {
				_, err := js.Publish(ctx, "FOO.A", []byte(fmt.Sprintf("%d", 1)))
				if err != nil {
					publishFailed <- err
				}
			}
		}()

		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		for i := range 1000 {

			select {
			case err := <-publishFailed:
				t.Fatalf("Publish error: %v", err)
			default:
			}

			msg, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			meta, err := msg.Metadata()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if meta.Sequence.Stream != uint64(i+1) {
				t.Fatalf("Unexpected sequence number: %d", meta.Sequence.Stream)
			}
		}
	})
}

func TestOrderedConsumerConfig(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		s, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		tests := []struct {
			name     string
			config   jetstream.OrderedConsumerConfig
			expected jetstream.ConsumerConfig
		}{
			{
				name:   "default config",
				config: jetstream.OrderedConsumerConfig{},
				expected: jetstream.ConsumerConfig{
					DeliverPolicy:     jetstream.DeliverAllPolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 5 * time.Minute,
					Replicas:          1,
					MemoryStorage:     true,
				},
			},
			{
				name: "custom inactive threshold",
				config: jetstream.OrderedConsumerConfig{
					InactiveThreshold: 10 * time.Second,
				},
				expected: jetstream.ConsumerConfig{
					DeliverPolicy:     jetstream.DeliverAllPolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
				},
			},
			{
				name: "custom opt start seq and inactive threshold",
				config: jetstream.OrderedConsumerConfig{
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					OptStartSeq:       10,
					InactiveThreshold: 10 * time.Second,
				},
				expected: jetstream.ConsumerConfig{
					OptStartSeq:       10,
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
				},
			},
			{
				name: "all fields customized, start with custom seq",
				config: jetstream.OrderedConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					OptStartSeq:       10,
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					InactiveThreshold: 10 * time.Second,
					HeadersOnly:       true,
					Metadata:          map[string]string{"foo": "a"},
				},
				expected: jetstream.ConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					OptStartSeq:       10,
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
					HeadersOnly:       true,
					Metadata:          map[string]string{"foo": "a"},
				},
			},
			{
				name: "all fields customized, start with custom time",
				config: jetstream.OrderedConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
					OptStartTime:      &time.Time{},
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					InactiveThreshold: 10 * time.Second,
					HeadersOnly:       true,
					Metadata:          map[string]string{"foo": "a"},
				},
				expected: jetstream.ConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					OptStartTime:      &time.Time{},
					DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
					HeadersOnly:       true,
					Metadata:          map[string]string{"foo": "a"},
				},
			},
			{
				name: "both start seq and time set, deliver policy start seq",
				config: jetstream.OrderedConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					OptStartSeq:       10,
					OptStartTime:      &time.Time{},
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					InactiveThreshold: 10 * time.Second,
					HeadersOnly:       true,
				},
				expected: jetstream.ConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					OptStartSeq:       10,
					OptStartTime:      nil,
					DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
					HeadersOnly:       true,
				},
			},
			{
				name: "both start seq and time set, deliver policy start time",
				config: jetstream.OrderedConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
					OptStartSeq:       10,
					OptStartTime:      &time.Time{},
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					InactiveThreshold: 10 * time.Second,
					HeadersOnly:       true,
				},
				expected: jetstream.ConsumerConfig{
					FilterSubjects:    []string{"foo.a", "foo.b"},
					OptStartSeq:       0,
					OptStartTime:      &time.Time{},
					DeliverPolicy:     jetstream.DeliverByStartTimePolicy,
					AckPolicy:         jetstream.AckNonePolicy,
					ReplayPolicy:      jetstream.ReplayOriginalPolicy,
					MaxDeliver:        -1,
					MaxWaiting:        512,
					InactiveThreshold: 10 * time.Second,
					Replicas:          1,
					MemoryStorage:     true,
					HeadersOnly:       true,
				},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				c, err := s.OrderedConsumer(context.Background(), test.config)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				cfg := c.CachedInfo().Config
				test.expected.Name = cfg.Name

				if test.config.Metadata != nil {
					for k, v := range test.config.Metadata {
						if cfg.Metadata[k] != v {
							t.Fatalf("Expected config %+v, got %+v", test.expected, cfg)
						}
					}
				}
				test.expected.Metadata = cfg.Metadata
				if !reflect.DeepEqual(test.expected, cfg) {
					t.Fatalf("Expected config %+v, got %+v", test.expected, cfg)
				}
			})
		}
	})
}

func TestOrderedConsumerMessagesNextWithTimeout(t *testing.T) {
	t.Run("with timeout option", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := context.Background()
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			// timeout when no messages are available
			start := time.Now()
			_, err = msgs.Next(jetstream.NextMaxWait(100 * time.Millisecond))
			elapsed := time.Since(start)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout error; got: %v", err)
			}
			if elapsed < 100*time.Millisecond || elapsed > 200*time.Millisecond {
				t.Fatalf("Timeout not respected; elapsed: %v", elapsed)
			}

			// Publish a message and verify it can be fetched
			if _, err := js.Publish(ctx, "FOO.A", []byte("msg1")); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}

			msg, err := msgs.Next(jetstream.NextMaxWait(1 * time.Second))
			if err != nil {
				t.Fatalf("Expected to receive message, got error: %v", err)
			}
			if string(msg.Data()) != "msg1" {
				t.Fatalf("Unexpected message data; got: %s", msg.Data())
			}
		})
	})

	t.Run("context and timeout provided", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := context.Background()
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			// ctx and timeout cannot be used together
			testCtx, testCancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer testCancel()

			_, err = msgs.Next(jetstream.NextMaxWait(500*time.Millisecond), jetstream.NextContext(testCtx))
			if err == nil {
				t.Fatal("Expected error when providing both NextMaxWait and NextContext")
			}
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			if !strings.Contains(err.Error(), "cannot specify both NextMaxWait and NextContext") {
				t.Fatalf("Expected specific error message, got: %v", err)
			}
		})
	})
}

func TestOrderedConsumerCloseConn(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 20*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		consumer, err := s.OrderedConsumer(context.Background(), jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Failed to create ordered consumer: %v", err)
		}

		gotConnClosedErr := make(chan struct{})

		time.AfterFunc(500*time.Millisecond, func() {
			nc.Close()
		})

		oc, err := consumer.Consume(func(msg jetstream.Msg) {
		}, jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
			if errors.Is(err, jetstream.ErrConnectionClosed) {
				close(gotConnClosedErr)
			}
		}))
		if err != nil {
			t.Fatalf("Failed to consume: %v", err)
		}

		select {
		case <-gotConnClosedErr:
		case <-time.After(2 * time.Second):
			t.Fatal("Timeout waiting for connection closed error")
		}

		select {
		case <-oc.Closed():
		case <-time.After(2 * time.Second):
			t.Fatalf("Timeout waiting for close")
		}
	})
}

func TestOrderedConsumerCustomPrefix(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		s, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "TEST",
			Subjects: []string{"TEST.*"},
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		t.Run("custom prefix is used", func(t *testing.T) {
			customPrefix := "test"
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
				NamePrefix: customPrefix,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			info := c.CachedInfo()
			if info == nil {
				t.Fatal("Expected consumer info, got nil")
			}

			expectedName := fmt.Sprintf("%s_1", customPrefix)
			if info.Name != expectedName {
				t.Errorf("Expected consumer name %q, got %q", expectedName, info.Name)
			}
		})

		t.Run("increments sequence on recreation", func(t *testing.T) {
			customPrefix := "test"
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
				NamePrefix: customPrefix,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Get initial consumer name
			info1 := c.CachedInfo()
			if info1 == nil {
				t.Fatal("Expected consumer info, got nil")
			}
			expectedName1 := fmt.Sprintf("%s_1", customPrefix)
			if info1.Name != expectedName1 {
				t.Errorf("Expected initial consumer name %q, got %q", expectedName1, info1.Name)
			}

			// Delete consumer to force recreation
			if err := s.DeleteConsumer(ctx, info1.Name); err != nil {
				t.Fatalf("Failed to delete consumer: %v", err)
			}

			// Publish message and consume to get the updated consumer name
			if _, err := js.Publish(ctx, "TEST.B", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}

			consName := make(chan string, 1)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				meta, _ := msg.Metadata()
				// Check if consumer was recreated with incremented sequence
				if meta.Consumer == fmt.Sprintf("%s_2", customPrefix) {
					consName <- meta.Consumer
				}
			})
			if err != nil {
				t.Fatalf("Failed to consume: %v", err)
			}
			defer cc.Stop()

			select {
			case name := <-consName:
				if name != fmt.Sprintf("%s_2", customPrefix) {
					t.Errorf("Expected recreated consumer name %q, got %q", fmt.Sprintf("%s_2", customPrefix), name)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Timeout waiting for consumer recreation")
			}
		})
	})
}

// fetchOneFromOrderedConsumer pulls a single message from the ordered
// consumer's current server-side consumer using a separate pull consumer
// handle, so the ordered consumer sees a gap in the delivery sequence.
func fetchOneFromOrderedConsumer(t *testing.T, js jetstream.JetStream, stream, name string) {
	t.Helper()
	ctx := newTesterCtx(t, 5*time.Second)
	cons, err := js.Consumer(ctx, stream, name)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	msgs, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	var fetched int
	for range msgs.Messages() {
		fetched++
	}
	if fetched != 1 {
		t.Fatalf("Unexpected fetched message count; want 1; got %d: %v", fetched, msgs.Error())
	}
}

// TestOrderedConsumerHeartbeat verifies that the heartbeat computed by the
// ordered consumer option parsing (5s by default) is the one actually used by
// the inner pull subscription, i.e. the value sent in idle_heartbeat of the
// pull requests. See #2181.
func TestOrderedConsumerHeartbeat(t *testing.T) {
	type pullReq struct {
		Expires   time.Duration `json:"expires"`
		Heartbeat time.Duration `json:"idle_heartbeat"`
	}

	// nextPullRequest reads the first pull request observed on the raw
	// $JS.API.CONSUMER.MSG.NEXT subscription and decodes its payload.
	nextPullRequest := func(t *testing.T, sub *nats.Subscription) pullReq {
		t.Helper()
		msg, err := sub.NextMsg(5 * time.Second)
		if err != nil {
			t.Fatalf("Timeout waiting for pull request: %v", err)
		}
		var req pullReq
		if err := json.Unmarshal(msg.Data, &req); err != nil {
			t.Fatalf("Unexpected error unmarshaling pull request %q: %v", msg.Data, err)
		}
		return req
	}

	t.Run("consume uses 5s default heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			sub, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.foo.>")
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()
			if err := nc.Flush(); err != nil {
				t.Fatalf("Error on flush: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			req := nextPullRequest(t, sub)
			if req.Heartbeat != 5*time.Second {
				t.Fatalf("Expected default ordered heartbeat 5s in pull request; got %s", req.Heartbeat)
			}
			if req.Expires != 30*time.Second {
				t.Fatalf("Expected default expiry 30s in pull request; got %s", req.Expires)
			}
		})
	})

	t.Run("consume preserves configured heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			sub, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.foo.>")
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()
			if err := nc.Flush(); err != nil {
				t.Fatalf("Error on flush: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {}, jetstream.PullHeartbeat(10*time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			req := nextPullRequest(t, sub)
			if req.Heartbeat != 10*time.Second {
				t.Fatalf("Expected configured heartbeat 10s in pull request; got %s", req.Heartbeat)
			}
		})
	})

	t.Run("consume with short expiry uses expiry/2 heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			sub, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.foo.>")
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()
			if err := nc.Flush(); err != nil {
				t.Fatalf("Error on flush: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {}, jetstream.PullExpiry(8*time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			req := nextPullRequest(t, sub)
			if req.Heartbeat != 4*time.Second {
				t.Fatalf("Expected expiry/2 heartbeat 4s in pull request; got %s", req.Heartbeat)
			}
			if req.Expires != 8*time.Second {
				t.Fatalf("Expected expiry 8s in pull request; got %s", req.Expires)
			}
		})
	})

	t.Run("messages uses 5s default heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			sub, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.foo.>")
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()
			if err := nc.Flush(); err != nil {
				t.Fatalf("Error on flush: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// The first pull request is only sent once Next is called.
			go func() {
				_, _ = it.Next()
			}()
			defer it.Stop()

			req := nextPullRequest(t, sub)
			if req.Heartbeat != 5*time.Second {
				t.Fatalf("Expected default ordered heartbeat 5s in pull request; got %s", req.Heartbeat)
			}
		})
	})

	t.Run("messages preserves configured heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			sub, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.foo.>")
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()
			if err := nc.Flush(); err != nil {
				t.Fatalf("Error on flush: %v", err)
			}

			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			it, err := c.Messages(jetstream.PullHeartbeat(10 * time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// The first pull request is only sent once Next is called.
			go func() {
				_, _ = it.Next()
			}()
			defer it.Stop()

			req := nextPullRequest(t, sub)
			if req.Heartbeat != 10*time.Second {
				t.Fatalf("Expected configured heartbeat 10s in pull request; got %s", req.Heartbeat)
			}
		})
	})
}

func TestOrderedConsumerFailedStartDoesNotBrickConsumer(t *testing.T) {
	t.Run("consume option failure", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if _, err := c.Consume(func(msg jetstream.Msg) {}, jetstream.PullExpiry(2*time.Second), jetstream.PullHeartbeat(2*time.Second)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			received := make(chan struct{}, 1)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				select {
				case received <- struct{}{}:
				default:
				}
			})
			if err != nil {
				t.Fatalf("Expected Consume retry to succeed after failed start, got: %v", err)
			}
			defer cc.Stop()
			if _, err := js.Publish(ctx, "FOO.1", []byte("hello")); err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
			select {
			case <-received:
			case <-time.After(5 * time.Second):
				t.Fatalf("Expected message to be delivered after retry")
			}
		})
	})

	t.Run("consume inner failure", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if _, err := c.Consume(func(msg jetstream.Msg) {}, jetstream.PullPriorityGroup("g1")); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Expected Consume retry to succeed after inner failure, got: %v", err)
			}
			cc.Stop()
		})
	})

	t.Run("messages failure", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if _, err := c.Messages(jetstream.PullPriorityGroup("g1")); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			iter, err := c.Messages()
			if err != nil {
				t.Fatalf("Expected Messages retry to succeed after failed start, got: %v", err)
			}
			iter.Stop()
		})
	})

	t.Run("fetch failure", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if _, err := c.Fetch(1, jetstream.FetchMaxWait(2*time.Second), jetstream.FetchHeartbeat(2*time.Second)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			// A failed first Fetch must not lock the consumer into fetch mode.
			cc, err := c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Expected Consume to succeed after failed Fetch, got: %v", err)
			}
			cc.Stop()
		})
	})

	t.Run("consume nil handler", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 10*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cc, err := c.Consume(nil)
			if cc != nil {
				cc.Stop()
			}
			if !errors.Is(err, jetstream.ErrHandlerRequired) {
				t.Fatalf("Expected ErrHandlerRequired, got: %v", err)
			}
			cc, err = c.Consume(func(msg jetstream.Msg) {})
			if err != nil {
				t.Fatalf("Expected Consume retry to succeed after nil handler, got: %v", err)
			}
			cc.Stop()
		})
	})
}
