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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	testservice "github.com/synadia-io/orbit.go/ntf-client"
)

func TestPullConsumerFetch(t *testing.T) {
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
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
				i++
			}
			if len(testMsgs) != i {
				t.Fatalf("Invalid number of messages received; want: %d; got: %d", len(testMsgs), i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})

	t.Run("delete consumer during fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs, err := c.Fetch(10)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}

			var i int
			for msg := range msgs.Messages() {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
				i++
			}
			if len(testMsgs) != i {
				t.Fatalf("Invalid number of messages received; want: %d; got: %d", len(testMsgs), i)
			}
			if !errors.Is(msgs.Error(), jetstream.ErrConsumerDeleted) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, msgs.Error())
			}
		})
	})

	t.Run("no options, fetch single messages one by one", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			res := make([]jetstream.Msg, 0)
			errs := make(chan error)
			done := make(chan struct{})
			go func() {
				for {
					if len(res) == len(testMsgs) {
						close(done)
						return
					}
					msgs, err := c.Fetch(1)
					if err != nil {
						errs <- err
						return
					}

					msg := <-msgs.Messages()
					if msg != nil {
						res = append(res, msg)
					}
					if err := msgs.Error(); err != nil {
						errs <- err
						return
					}
				}
			}()

			time.Sleep(10 * time.Millisecond)
			publishTestMsgs(t, js)
			select {
			case err := <-errs:
				t.Fatalf("Unexpected error: %v", err)
			case <-done:
				if len(res) != len(testMsgs) {
					t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(res))
				}
			}
			for i, msg := range res {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
			}
		})
	})

	t.Run("with no wait, no messages at the time of request", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.FetchNoWait(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			publishTestMsgs(t, js)

			msg := <-msgs.Messages()
			if msg != nil {
				t.Fatalf("Expected no messages; got: %s", string(msg.Data()))
			}
		})
	})

	t.Run("with no wait, some messages available", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			time.Sleep(50 * time.Millisecond)
			msgs, err := c.FetchNoWait(10)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			publishTestMsgs(t, js)

			var msgsNum int
			for range msgs.Messages() {
				msgsNum++
			}
			if err != nil {
				t.Fatalf("Unexpected error during fetch: %v", err)
			}

			if msgsNum != len(testMsgs) {
				t.Fatalf("Expected %d messages, got: %d", len(testMsgs), msgsNum)
			}
		})
	})

	t.Run("with timeout", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Fetch(5, jetstream.FetchMaxWait(50*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msg := <-msgs.Messages()
			if msg != nil {
				t.Fatalf("Expected no messages; got: %s", string(msg.Data()))
			}
		})
	})

	for _, test := range []struct {
		name     string
		batch    int
		maxBytes int
		want     int
	}{
		{name: "byte limit reached first", batch: 5, maxBytes: 2500, want: 2},
		{name: "message limit reached first", batch: 2, maxBytes: 10000, want: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
				ctx := newTesterCtx(t, 5*time.Second)
				s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
				if err != nil {
					t.Fatal(err)
				}
				c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Name: "con", AckPolicy: jetstream.AckExplicitPolicy})
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 5; i++ {
					if _, err := js.Publish(ctx, testSubject, make([]byte, 1000)); err != nil {
						t.Fatal(err)
					}
				}
				msgs, err := c.Fetch(test.batch, jetstream.FetchMaxBytes(test.maxBytes), jetstream.FetchMaxWait(time.Second))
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
				if got != test.want {
					t.Fatalf("Expected %d messages; got: %d", test.want, got)
				}
			})
		})
	}

	t.Run("with invalid max bytes option", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Fetch(5, jetstream.FetchMaxBytes(0)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("with invalid timeout value", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			_, err = c.Fetch(5, jetstream.FetchMaxWait(-50*time.Millisecond))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("consumer does not exist", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			publishTestMsgs(t, js)
			// fetch 5 messages, should return normally
			msgs, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			var i int
			for range msgs.Messages() {
				i++
			}
			if i != len(testMsgs) {
				t.Fatalf("Expected %d messages; got: %d", len(testMsgs), i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}

			// fetch again, should timeout without any error
			msgs, err = c.Fetch(5, jetstream.FetchMaxWait(200*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			select {
			case _, ok := <-msgs.Messages():
				if ok {
					t.Fatalf("Expected channel to be closed")
				}
			case <-time.After(1 * time.Second):
				t.Fatalf("Expected channel to be closed")
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}

			// delete the consumer, at this point server should stop sending heartbeats for pull requests
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}
			msgs, err = c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			select {
			case _, ok := <-msgs.Messages():
				if ok {
					t.Fatalf("Expected channel to be closed")
				}
			case <-time.After(1 * time.Second):
				t.Fatalf("Expected channel to be closed")
			}
			if !errors.Is(msgs.Error(), nats.ErrNoResponders) {
				t.Fatalf("Expected error: %v; got: %v", nats.ErrNoResponders, err)
			}
		})
	})

	t.Run("with invalid heartbeat value", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// default expiry (30s), hb too large
			_, err = c.Fetch(5, jetstream.FetchHeartbeat(20*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}

			// custom expiry, hb too large
			_, err = c.Fetch(5, jetstream.FetchHeartbeat(2*time.Second), jetstream.FetchMaxWait(3*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}

			// negative heartbeat
			_, err = c.Fetch(5, jetstream.FetchHeartbeat(-2*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("with context", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// pull request should expire before client timeout
			ctx2, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result, err := c.Fetch(1, jetstream.FetchContext(ctx2))
			if err != nil {
				t.Fatalf("Unexpected error from Fetch: %v", err)
			}
			msg, ok := <-result.Messages()
			if ok {
				t.Fatalf("Expected no message, got: %v", msg)
			}
			if result.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", result.Error())
			}

			// Test context cancellation
			ctx3, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(50 * time.Millisecond)
				cancel()
			}()
			result, err = c.Fetch(1, jetstream.FetchContext(ctx3))
			if err != nil {
				t.Fatalf("Unexpected error from Fetch: %v", err)
			}
			msg = <-result.Messages()
			if msg != nil {
				t.Fatalf("Expected no message, got: %v", msg)
			}
			err = result.Error()
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Expected context canceled error, got: %v", err)
			}

			// Test mutual exclusion with FetchMaxWait
			ctx4, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err = c.Fetch(1, jetstream.FetchContext(ctx4), jetstream.FetchMaxWait(time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected mutual exclusion error, got: %v", err)
			}

			// Test already expired context
			expiredCtx, cancel := context.WithTimeout(context.Background(), -time.Second)
			defer cancel()
			_, err = c.Fetch(1, jetstream.FetchContext(expiredCtx))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected invalid option error, got: %v", err)
			}
		})
	})
}

func TestPullConsumerMessagesConcurrentStopAndDrain(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 5*time.Second)

		_, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "FOO",
			Subjects: []string{"FOO.>"},
		})
		if err != nil {
			t.Fatalf("create stream: %v", err)
		}

		consumer, err := js.CreateOrUpdateConsumer(ctx, "FOO", jetstream.ConsumerConfig{
			Durable:   "race-consumer",
			AckPolicy: jetstream.AckExplicitPolicy,
		})
		if err != nil {
			t.Fatalf("create consumer: %v", err)
		}

		messages, err := consumer.Messages()
		if err != nil {
			t.Fatalf("messages: %v", err)
		}

		start := make(chan struct{})
		var ready, done sync.WaitGroup
		ready.Add(2)
		done.Add(2)

		go func() {
			defer done.Done()
			ready.Done()
			<-start
			messages.Stop()
		}()

		go func() {
			defer done.Done()
			ready.Done()
			<-start
			nc.Drain()
		}()

		ready.Wait()
		time.Sleep(2 * time.Millisecond)
		close(start)
		done.Wait()
	})
}

func TestPullConsumerFetchRace(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 5*time.Second)

		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		for i := 0; i < 3; i++ {
			if _, err := js.Publish(context.Background(), "FOO.123", []byte(fmt.Sprintf("msg-%d", i))); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
		msgs, err := c.Fetch(5)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		errCh := make(chan error)
		go func() {
			for {
				err := msgs.Error()
				if err != nil {
					errCh <- err
					return
				}
			}
		}()
		deleteErrCh := make(chan error, 1)
		go func() {
			time.Sleep(100 * time.Millisecond)
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				deleteErrCh <- err
			}
			close(deleteErrCh)
		}()

		var i int
		for msg := range msgs.Messages() {
			if string(msg.Data()) != fmt.Sprintf("msg-%d", i) {
				t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, fmt.Sprintf("msg-%d", i), string(msg.Data()))
			}
			i++
		}
		if i != 3 {
			t.Fatalf("Invalid number of messages received; want: %d; got: %d", 3, i)
		}
		select {
		case err := <-errCh:
			if !errors.Is(err, jetstream.ErrConsumerDeleted) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, err)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, nil)
		}

		// wait until the consumer is deleted, otherwise we may close the connection
		// before the consumer delete response is received
		select {
		case ert, ok := <-deleteErrCh:
			if !ok {
				break
			}
			t.Fatalf("Error deleting consumer: %s", ert)
		case <-time.After(1 * time.Second):
			t.Fatalf("Expected done to be closed")
		}
	})
}

// deliveredMsgSize publishes, fetches and acks a probe message and returns its
// size as counted against max bytes, which depends on the server's ack subject.
func deliveredMsgSize(t *testing.T, js jetstream.JetStream, c jetstream.Consumer, subject string, data []byte) int {
	t.Helper()
	if _, err := js.Publish(context.Background(), subject, data); err != nil {
		t.Fatalf("Unexpected error during publish: %s", err)
	}
	msgs, err := c.Fetch(1)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	var size int
	for msg := range msgs.Messages() {
		if err := msg.Ack(); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		size = len(msg.Subject()) + len(msg.Reply()) + len(msg.Data())
	}
	if size == 0 {
		t.Fatalf("Expected a message; got error: %v", msgs.Error())
	}
	return size
}

func TestPullConsumerFetchBytes(t *testing.T) {
	testSubject := "FOO.123"
	msg := [10]byte{}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream, count int) {
		for i := 0; i < count; i++ {
			if _, err := js.Publish(context.Background(), testSubject, msg[:]); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}
	t.Run("no options, exact byte count received", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, Name: "con"})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			size := deliveredMsgSize(t, js, c, testSubject, msg[:])
			publishTestMsgs(t, js, 5)
			msgs, err := c.FetchBytes(5 * size)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				msg.Ack()
				i++
			}
			if i != 5 {
				t.Fatalf("Expected 5 messages; got: %d", i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})

	t.Run("no options, last msg does not fit max bytes", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, Name: "con"})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			size := deliveredMsgSize(t, js, c, testSubject, msg[:])
			publishTestMsgs(t, js, 5)
			msgs, err := c.FetchBytes(5*size - 1)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				msg.Ack()
				i++
			}
			if i != 4 {
				t.Fatalf("Expected 4 messages; got: %d", i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})
	t.Run("no options, single msg is too large", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, Name: "con"})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js, 5)
			msgs, err := c.FetchBytes(30)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				msg.Ack()
				i++
			}
			if i != 0 {
				t.Fatalf("Expected 0 messages; got: %d", i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})

	t.Run("timeout waiting for messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, Name: "con"})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js, 5)
			msgs, err := c.FetchBytes(1000, jetstream.FetchMaxWait(50*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				msg.Ack()
				i++
			}
			if i != 5 {
				t.Fatalf("Expected 5 messages; got: %d", i)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})

	t.Run("consumer does not exist", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// fetch again, should timeout without any error
			msgs, err := c.FetchBytes(5, jetstream.FetchMaxWait(200*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			select {
			case _, ok := <-msgs.Messages():
				if ok {
					t.Fatalf("Expected channel to be closed")
				}
			case <-time.After(1 * time.Second):
				t.Fatalf("Expected channel to be closed")
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}

			// delete the consumer
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}
			msgs, err = c.FetchBytes(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			select {
			case _, ok := <-msgs.Messages():
				if ok {
					t.Fatalf("Expected channel to be closed")
				}
			case <-time.After(1 * time.Second):
				t.Fatalf("Expected channel to be closed")
			}
			if !errors.Is(msgs.Error(), nats.ErrNoResponders) {
				t.Fatalf("Expected error: %v; got: %v", nats.ErrNoResponders, err)
			}
		})
	})

	t.Run("with invalid heartbeat value", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// default expiry (30s), hb too large
			_, err = c.FetchBytes(5, jetstream.FetchHeartbeat(20*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}

			// custom expiry, hb too large
			_, err = c.FetchBytes(5, jetstream.FetchHeartbeat(2*time.Second), jetstream.FetchMaxWait(3*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}

			// negative heartbeat
			_, err = c.FetchBytes(5, jetstream.FetchHeartbeat(-2*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.FetchBytes(1000, jetstream.FetchMaxBytes(1000)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("defaults are capped at consumer request limits", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5, MaxRequestExpires: 5 * time.Second}, 20)
			sent := pullRequests(t, nc, "foo")
			cancelCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			for _, test := range []struct {
				name      string
				opts      []jetstream.FetchOpt
				heartbeat time.Duration
			}{
				{name: "no options"},
				{name: "context without deadline", opts: []jetstream.FetchOpt{jetstream.FetchContext(cancelCtx)}},
				{name: "heartbeat", opts: []jetstream.FetchOpt{jetstream.FetchHeartbeat(10 * time.Second)}, heartbeat: 2500 * time.Millisecond},
			} {
				t.Run(test.name, func(t *testing.T) {
					before := len(sent())
					msgs, err := c.FetchBytes(1<<20, test.opts...)
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					var received int
					for msg := range msgs.Messages() {
						msg.Ack()
						received++
					}
					if msgs.Error() != nil {
						t.Fatalf("Unexpected error: %v", msgs.Error())
					}
					if received != 5 {
						t.Fatalf("Expected 5 messages; got %d", received)
					}
					want := pullRequestPayload{Batch: 5, Expires: 5 * time.Second, Heartbeat: test.heartbeat}
					if got := waitForPullRequest(t, sent, before); got != want {
						t.Fatalf("Unexpected pull request; want %+v; got %+v", want, got)
					}
				})
			}

			t.Run("explicit max wait is sent as given", func(t *testing.T) {
				msgs, err := c.FetchBytes(1<<20, jetstream.FetchMaxWait(30*time.Second))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				for range msgs.Messages() {
					t.Fatalf("Unexpected message")
				}
				if !errors.Is(msgs.Error(), jetstream.ErrMaxRequestExceeded) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMaxRequestExceeded, msgs.Error())
				}
			})
		})
	})
}

func TestPullConsumerFetch_WithCluster(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}

	name := "cluster"
	stream := jetstream.StreamConfig{
		Name:     name,
		Replicas: 1,
		Subjects: []string{"FOO.*"},
	}
	t.Run("no options", func(t *testing.T) {
		withJSCluster(t, 3, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, _ *testservice.Instance) {
			ctx := newTesterCtx(t, 5*time.Second)
			if _, err := js.CreateStream(ctx, stream); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			s, err := js.Stream(ctx, stream.Name)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs, err := c.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			var i int
			for msg := range msgs.Messages() {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
				i++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error during fetch: %v", msgs.Error())
			}
		})
	})

	t.Run("with no wait, no messages at the time of request", func(t *testing.T) {
		withJSCluster(t, 3, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, _ *testservice.Instance) {
			ctx := newTesterCtx(t, 5*time.Second)
			if _, err := js.CreateStream(ctx, stream); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			s, err := js.Stream(ctx, stream.Name)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.FetchNoWait(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			publishTestMsgs(t, js)

			msg := <-msgs.Messages()
			if msg != nil {
				t.Fatalf("Expected no messages; got: %s", string(msg.Data()))
			}
		})
	})
}

func TestPullConsumerMessages(t *testing.T) {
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()

			// calling Stop() multiple times should have no effect
			it.Stop()
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			for i, msg := range msgs {
				if string(msg.Data()) != testMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
			}
			_, err = it.Next()
			if err == nil || !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}
		})
	})

	t.Run("with custom batch size", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.PullMaxMessages(3))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			time.Sleep(10 * time.Millisecond)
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

	t.Run("with max fitting 1 message", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			size := deliveredMsgSize(t, js, c, testSubject, []byte("m0"))
			// subscribe to next request subject to verify how many next requests were sent
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.PullMaxBytes(size))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			time.Sleep(10 * time.Millisecond)
			requestsNum, _, err := sub.Pending()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// with batch size set to 1, and 5 messages published on subject, there should be a total of 5 requests sent
			if requestsNum < 5 {
				t.Fatalf("Unexpected number of requests sent; want at least 5; got %d", requestsNum)
			}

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

	t.Run("remove consumer when fetching messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)
			}
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}
			_, err = it.Next()
			if !errors.Is(err, jetstream.ErrConsumerDeleted) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, err)
			}
			publishTestMsgs(t, js)
			time.Sleep(50 * time.Millisecond)
			_, err = it.Next()
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with custom max bytes", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			size := deliveredMsgSize(t, js, c, testSubject, []byte("m0"))
			// subscribe to next request subject to verify how many next requests were sent
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.PullMaxBytes(2 * size))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			time.Sleep(10 * time.Millisecond)
			requestsNum, _, err := sub.Pending()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if requestsNum < 3 {
				t.Fatalf("Unexpected number of requests sent; want at least 3; got %d", requestsNum)
			}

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

	t.Run("with batch size set to 1", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// subscribe to next request subject to verify how many next requests were sent
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.PullMaxMessages(1))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			time.Sleep(10 * time.Millisecond)
			requestsNum, _, err := sub.Pending()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// with batch size set to 1, and 5 messages published on subject, there should be a total of 5 requests sent
			if requestsNum != 5 {
				t.Fatalf("Unexpected number of requests sent; want 5; got %d", requestsNum)
			}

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

	t.Run("with auto unsubscribe", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Minute)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "test", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for i := 0; i < 100; i++ {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages(jetstream.StopAfter(50), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for i := 0; i < 50; i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				if err := msg.DoubleAck(ctx); err != nil {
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

	t.Run("with auto unsubscribe concurrent", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Minute)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "test", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			it, err := c.Messages(jetstream.StopAfter(50), jetstream.PullMaxMessages(40))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for i := 0; i < 100; i++ {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}

			var mu sync.Mutex // Mutex to guard the msgs slice.
			msgs := make([]jetstream.Msg, 0)
			var wg sync.WaitGroup

			wg.Add(50)
			for i := 0; i < 50; i++ {
				go func() {
					defer wg.Done()

					msg, err := it.Next()
					if err != nil {
						return
					}

					ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					if err := msg.DoubleAck(ctx); err == nil {
						// Only append the msg if ack is successful.
						mu.Lock()
						msgs = append(msgs, msg)
						mu.Unlock()
					}
				}()
			}

			wg.Wait()

			// Call Next in a goroutine so we can timeout if it doesn't return.
			errs := make(chan error)
			go func() {
				// This call should return the error ErrMsgIteratorClosed.
				_, err := it.Next()
				errs <- err
			}()

			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()

			select {
			case <-timer.C:
				t.Fatal("Timed out waiting for Next() to return")
			case err := <-errs:
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			mu.Lock()
			wantLen, gotLen := 50, len(msgs)
			mu.Unlock()
			if wantLen != gotLen {
				t.Fatalf("Unexpected received message count; want %d; got %d", wantLen, gotLen)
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

	t.Run("create iterator, stop, then create again", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			time.Sleep(10 * time.Millisecond)

			publishTestMsgs(t, js)
			it, err = c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if msg == nil {
					break
				}
				msg.Ack()
				msgs = append(msgs, msg)

			}
			it.Stop()
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			expectedMsgs := append(testMsgs, testMsgs...)
			for i, msg := range msgs {
				if string(msg.Data()) != expectedMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
			}
		})
	})

	t.Run("with invalid batch size", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			_, err = c.Messages(jetstream.PullMaxMessages(-1))
			if err == nil || !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msgs := make([]jetstream.Msg, 0)
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			done := make(chan struct{})
			errs := make(chan error)
			publishTestMsgs(t, js)
			go func() {
				for i := 0; i < 2*len(testMsgs); i++ {
					msg, err := it.Next()
					if err != nil {
						errs <- err
						return
					}
					msg.Ack()
					msgs = append(msgs, msg)
				}
				done <- struct{}{}
			}()
			time.Sleep(10 * time.Millisecond)
			// restart the server
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			publishTestMsgs(t, js)

			select {
			case <-done:
				if len(msgs) != 2*len(testMsgs) {
					t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
				}
			case err := <-errs:
				t.Fatalf("Unexpected error: %s", err)
			}
		})
	})

	t.Run("with server restart and short Next timeout", func(t *testing.T) {
		// Reconnect handling used to be tracked per Next call, so a reconnect
		// that completed between two short Next calls was never acted on: the
		// pull request parked on the old server was still counted as pending,
		// no new pull request was sent and the iterator went silent on a
		// healthy connection.
		withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			var received atomic.Int32
			done := make(chan struct{})
			errs := make(chan error, 1)
			go func() {
				for received.Load() < int32(2*len(testMsgs)) {
					msg, err := it.Next(jetstream.NextMaxWait(100 * time.Millisecond))
					if errors.Is(err, nats.ErrTimeout) {
						continue
					}
					if err != nil {
						errs <- err
						return
					}
					msg.Ack()
					received.Add(1)
				}
				close(done)
			}()

			publishTestMsgs(t, js)
			checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
				if n := received.Load(); n != int32(len(testMsgs)) {
					return fmt.Errorf("expected %d messages before restart; got %d", len(testMsgs), n)
				}
				return nil
			})

			// restart the server; the reconnect completes while no Next call
			// is in flight for long enough to observe it
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			publishTestMsgs(t, js)

			select {
			case <-done:
			case err := <-errs:
				t.Fatalf("Unexpected error: %s", err)
			case <-time.After(10 * time.Second):
				t.Fatalf("Timeout waiting for messages after restart; got %d of %d", received.Load(), 2*len(testMsgs))
			}
		})
	})

	t.Run("with graceful shutdown", func(t *testing.T) {
		cases := map[string]func(jetstream.MessagesContext){
			"stop":  func(mc jetstream.MessagesContext) { mc.Stop() },
			"drain": func(mc jetstream.MessagesContext) { mc.Drain() },
		}

		for name, unsubscribe := range cases {
			t.Run(name, func(t *testing.T) {
				withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
					ctx := newTesterCtx(t, 5*time.Second)
					s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}

					it, err := c.Messages()
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}

					publishTestMsgs(t, js)

					errs := make(chan error)
					msgs := make([]jetstream.Msg, 0)

					go func() {
						for {
							msg, err := it.Next()
							if err != nil {
								errs <- err
								return
							}
							msg.Ack()
							msgs = append(msgs, msg)
						}
					}()

					time.Sleep(10 * time.Millisecond)
					unsubscribe(it) // Next() should return ErrMsgIteratorClosed

					timer := time.NewTimer(5 * time.Second)
					defer timer.Stop()

					select {
					case <-timer.C:
						t.Fatal("Timed out waiting for Next() to return")
					case err := <-errs:
						if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
							t.Fatalf("Unexpected error: %v", err)
						}

						if len(msgs) != len(testMsgs) {
							t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
						}
					}
				})
			})
		}
	})

	t.Run("with idle heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// remove consumer to force missing heartbeats
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}

			it, err := c.Messages(jetstream.PullHeartbeat(500 * time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()
			now := time.Now()
			_, err = it.Next()
			elapsed := time.Since(now)
			if !errors.Is(err, jetstream.ErrNoHeartbeat) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrNoHeartbeat, err)
			}
			// we should get missing heartbeat error after approximately 2*heartbeat interval
			if elapsed < time.Second || elapsed > 1500*time.Millisecond {
				t.Fatalf("Unexpected elapsed time; want 1-1.5s; got %v", elapsed)
			}
		})
	})

	t.Run("no messages received after stop", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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
				it.Stop()
			}()
			for i := 0; i < 2; i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(80 * time.Millisecond)
				msg.Ack()
				msgs = append(msgs, msg)
			}
			_, err = it.Next()
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
			}

			if len(msgs) != 2 {
				t.Fatalf("Unexpected received message count after drain; want %d; got %d", len(testMsgs), len(msgs))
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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
			for i := 0; i < len(testMsgs); i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatal(err)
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

	t.Run("with max messages and per fetch size limit", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// subscribe to next request subject to verify how many next requests were sent
			// and whether both thresholds work as expected
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()

			it, err := c.Messages(jetstream.PullMaxMessagesWithBytesLimit(10, 1024))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			smallMsg := nats.Msg{
				Subject: "FOO.A",
				Data:    []byte("msg"),
			}
			// publish 10 small messages
			for i := 0; i < 10; i++ {
				if _, err := js.PublishMsg(ctx, &smallMsg); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}

			for i := 0; i < 10; i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msg.Ack()
			}

			// we should get 2 pull requests
			for range 2 {
				fetchReq, err := sub.NextMsg(100 * time.Millisecond)
				if err != nil {
					t.Fatalf("Error on next msg: %v", err)
				}
				if !bytes.Contains(fetchReq.Data, []byte(`"max_bytes":1024`)) {
					t.Fatalf("Unexpected fetch request: %s", fetchReq.Data)
				}
			}
			// make sure no more requests were sent
			_, err = sub.NextMsg(100 * time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout error; got: %v", err)
			}

			// now publish 10 large messages, almost hitting the limit
			// we need to account for the total message size (which includes js ack reply subject)
			largeMsg := nats.Msg{
				Subject: "FOO.B",
				Data:    make([]byte, 950),
			}
			for range 10 {
				if _, err := js.PublishMsg(ctx, &largeMsg); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}

			for i := 0; i < 10; i++ {
				msg, err := it.Next()
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msg.Ack()
			}
			// we expect 10 pull requests
			for range 9 {
				fetchReq, err := sub.NextMsg(100 * time.Millisecond)
				if err != nil {
					t.Fatalf("Error on next msg: %v", err)
				}
				if !bytes.Contains(fetchReq.Data, []byte(`"max_bytes":1024`)) {
					t.Fatalf("Unexpected fetch request: %s", fetchReq.Data)
				}
			}
			_, err = sub.NextMsg(100 * time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout error; got: %v", err)
			}

			it.Stop()
		})
	})

	t.Run("defaults are capped at consumer request limits", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5, MaxRequestExpires: 5 * time.Second}, 20)
			sent := pullRequests(t, nc, "foo")

			it, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			for range 20 {
				msg, err := it.Next(jetstream.NextMaxWait(5 * time.Second))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msg.Ack()
			}
			want := pullRequestPayload{Batch: 5, Expires: 5 * time.Second, Heartbeat: 2500 * time.Millisecond}
			if got := waitForPullRequest(t, sent, 0); got != want {
				t.Fatalf("Unexpected pull request; want %+v; got %+v", want, got)
			}
		})
	})

	t.Run("explicit options over the limit are retried until it is raised", func(t *testing.T) {
		for _, test := range requestLimitTests {
			// a short NextMaxWait must not prevent the retry
			for _, wait := range []time.Duration{5 * time.Second, 200 * time.Millisecond} {
				t.Run(fmt.Sprintf("%s, next max wait %v", test.name, wait), func(t *testing.T) {
					withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
						ctx := newTesterCtx(t, 20*time.Second)
						s, c := limitedConsumer(t, ctx, js, test.limits, 5)
						sent := pullRequests(t, nc, "foo")

						opts := []jetstream.PullMessagesOpt{test.expiry, jetstream.PullHeartbeat(500 * time.Millisecond)}
						if test.maxBytes != 0 {
							opts = append(opts, test.maxBytes)
						} else {
							opts = append(opts, test.batch)
						}
						it, err := c.Messages(opts...)
						if err != nil {
							t.Fatalf("Unexpected error: %v", err)
						}
						defer it.Stop()

						start := time.Now()
						var rejected int
						for rejected < 3 {
							if time.Since(start) > 5*time.Second {
								t.Fatalf("Received %d errors", rejected)
							}
							msg, err := it.Next(jetstream.NextMaxWait(wait))
							switch {
							case errors.Is(err, jetstream.ErrMaxRequestExceeded):
								rejected++
							case errors.Is(err, nats.ErrTimeout):
							default:
								t.Fatalf("Expected error: %v; got message: %v, error: %v", jetstream.ErrMaxRequestExceeded, msg, err)
							}
						}
						// the pull is retried every 2x heartbeat
						if elapsed := time.Since(start); elapsed < 1500*time.Millisecond {
							t.Fatalf("Retried too fast: %v", elapsed)
						}
						if n := len(sent()); n > 4 {
							t.Fatalf("Too many pull requests: %d", n)
						}

						if _, err := s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
							t.Fatalf("Unexpected error: %v", err)
						}
						start = time.Now()
						for received := 0; received < 5; {
							if time.Since(start) > 5*time.Second {
								t.Fatalf("Received %d of 5 messages", received)
							}
							msg, err := it.Next(jetstream.NextMaxWait(wait))
							switch {
							case err == nil:
								msg.Ack()
								received++
							// a rejection sent before the update may still be queued
							case errors.Is(err, jetstream.ErrMaxRequestExceeded), errors.Is(err, nats.ErrTimeout):
							default:
								t.Fatalf("Unexpected error: %v", err)
							}
						}
					})
				})
			}
		}
	})

	t.Run("missing heartbeat is reported after a rejected pull is retried", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5}, 0)

			it, err := c.Messages(jetstream.PullMaxMessages(10), jetstream.PullExpiry(time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			if _, err := it.Next(jetstream.NextMaxWait(5 * time.Second)); !errors.Is(err, jetstream.ErrMaxRequestExceeded) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMaxRequestExceeded, err)
			}
			// with the consumer gone the retried pull gets no heartbeat
			if err := s.DeleteConsumer(ctx, "cons"); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			start := time.Now()
			for {
				if time.Since(start) > 5*time.Second {
					t.Fatalf("Missing heartbeat was not reported")
				}
				_, err := it.Next(jetstream.NextMaxWait(5 * time.Second))
				if errors.Is(err, jetstream.ErrNoHeartbeat) {
					return
				}
			}
		})
	})

	t.Run("max bytes with low max request batch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5}, 50)
			var dropped atomic.Int32
			nc.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				if errors.Is(err, nats.ErrSlowConsumer) {
					dropped.Add(1)
				}
			})

			it, err := c.Messages(jetstream.PullMaxBytes(1 << 20))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			for i := range 50 {
				msg, err := it.Next(jetstream.NextMaxWait(5 * time.Second))
				if err != nil {
					t.Fatalf("Unexpected error after %d messages: %v", i, err)
				}
				msg.Ack()
				time.Sleep(10 * time.Millisecond)
			}
			if n := dropped.Load(); n != 0 {
				t.Fatalf("Messages were dropped by a slow consumer %d times", n)
			}
		})
	})

	t.Run("rejected pull is not retried while another one is live", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{}, 0)
			sent := pullRequests(t, nc, "foo")

			it, err := c.Messages(jetstream.PullMaxMessages(10), jetstream.PullThresholdMessages(8), jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			// the first pull is accepted and stays open
			if _, err := it.Next(jetstream.NextMaxWait(200 * time.Millisecond)); !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected error: %v; got: %v", nats.ErrTimeout, err)
			}
			if _, err := s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy, MaxRequestBatch: 2}); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// consuming 3 messages sends a second pull, which is rejected
			for range 3 {
				if _, err := js.Publish(ctx, "FOO.1", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			var received, rejected int
			for start := time.Now(); time.Since(start) < 3*time.Second; {
				msg, err := it.Next(jetstream.NextMaxWait(200 * time.Millisecond))
				switch {
				case err == nil:
					msg.Ack()
					received++
				case errors.Is(err, jetstream.ErrMaxRequestExceeded):
					rejected++
				case errors.Is(err, nats.ErrTimeout):
				default:
					t.Fatalf("Unexpected error: %v", err)
				}
			}
			if received != 3 || rejected != 1 {
				t.Fatalf("Expected 3 messages and 1 rejection; got %d and %d", received, rejected)
			}
			if n := len(sent()); n != 2 {
				t.Fatalf("Expected 2 pull requests; got %d", n)
			}
		})
	})

	t.Run("very short next max wait does not report a missing heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5}, 0)

			it, err := c.Messages(jetstream.PullMaxMessages(10), jetstream.PullExpiry(time.Second), jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			var rejected int
			for start := time.Now(); time.Since(start) < 4*time.Second; {
				_, err := it.Next(jetstream.NextMaxWait(time.Microsecond))
				switch {
				case errors.Is(err, jetstream.ErrMaxRequestExceeded):
					rejected++
				case errors.Is(err, nats.ErrTimeout):
				default:
					t.Fatalf("Unexpected error: %v", err)
				}
			}
			if rejected < 3 {
				t.Fatalf("Expected at least 3 rejections; got %d", rejected)
			}
		})
	})

	t.Run("rejected pull is not retried while disconnected", func(t *testing.T) {
		withJSServerInstance(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
			ctx := newTesterCtx(t, 30*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5}, 0)
			sent := pullRequests(t, nc, "foo")

			it, err := c.Messages(jetstream.PullMaxMessages(10), jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer it.Stop()

			if _, err := it.Next(jetstream.NextMaxWait(5 * time.Second)); !errors.Is(err, jetstream.ErrMaxRequestExceeded) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMaxRequestExceeded, err)
			}
			inst.StopServer(t, inst.Servers[0])
			checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
				if nc.IsConnected() {
					return errors.New("still connected")
				}
				return nil
			})
			// stay disconnected past the retry deadline
			if _, err := it.Next(jetstream.NextMaxWait(2 * time.Second)); !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected error: %v; got: %v", nats.ErrTimeout, err)
			}
			inst.StartServer(t, inst.Servers[0])
			checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
				if !nc.IsConnected() {
					return errors.New("not connected")
				}
				return nil
			})
			if _, err := it.Next(jetstream.NextMaxWait(500 * time.Millisecond)); err != nil && !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, jetstream.ErrMaxRequestExceeded) {
				t.Fatalf("Unexpected error: %v", err)
			}
			// the first pull, and one after the reconnect
			if reqs := sent(); len(reqs) != 2 {
				t.Fatalf("Expected 2 pull requests; got %d: %+v", len(reqs), reqs)
			}
		})
	})

	t.Run("rejected pull is not retried while messages are buffered", func(t *testing.T) {
		for _, test := range []struct {
			name   string
			limits jetstream.ConsumerConfig
			opt    jetstream.PullMessagesOpt
		}{
			{name: "max messages", opt: jetstream.PullMaxMessages(10)},
			{name: "max bytes", limits: jetstream.ConsumerConfig{MaxRequestBatch: 10}, opt: jetstream.PullMaxBytes(1 << 20)},
		} {
			t.Run(test.name, func(t *testing.T) {
				withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
					ctx := newTesterCtx(t, 20*time.Second)
					s, c := limitedConsumer(t, ctx, js, test.limits, 6)
					var dropped atomic.Int32
					nc.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
						if errors.Is(err, nats.ErrSlowConsumer) {
							dropped.Add(1)
						}
					})
					publish := func(n int) {
						t.Helper()
						for range n {
							if _, err := js.Publish(ctx, "FOO.1", []byte("msg")); err != nil {
								t.Fatalf("Unexpected error during publish: %s", err)
							}
						}
					}
					setMaxRequestBatch := func(n int) {
						t.Helper()
						if _, err := s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy, MaxRequestBatch: n}); err != nil {
							t.Fatalf("Unexpected error: %v", err)
						}
					}

					it, err := c.Messages(test.opt, jetstream.PullHeartbeat(500*time.Millisecond), jetstream.PullExpiry(10*time.Second))
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					defer it.Stop()
					next := func() {
						t.Helper()
						msg, err := it.Next(jetstream.NextMaxWait(5 * time.Second))
						if err != nil {
							t.Fatalf("Unexpected error: %v", err)
						}
						msg.Ack()
					}

					for range 6 {
						next()
					}
					// the refill for the 6 messages read is rejected
					setMaxRequestBatch(5)
					if _, err := it.Next(jetstream.NextMaxWait(5 * time.Second)); !errors.Is(err, jetstream.ErrMaxRequestExceeded) {
						t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMaxRequestExceeded, err)
					}
					// the first pull delivers the rest while nothing is read
					publish(4)
					time.Sleep(1500 * time.Millisecond)
					setMaxRequestBatch(10)
					publish(20)

					for range 24 {
						time.Sleep(20 * time.Millisecond)
						next()
					}
					if n := dropped.Load(); n != 0 {
						t.Fatalf("Messages were dropped by a slow consumer %d times", n)
					}
				})
			})
		}
	})
}

// pullRequests records the pull requests sent for any consumer of the stream.
func pullRequests(t *testing.T, nc *nats.Conn, stream string) func() []pullRequestPayload {
	t.Helper()
	var mu sync.Mutex
	var reqs []pullRequestPayload
	_, err := nc.Subscribe("$JS.API.CONSUMER.MSG.NEXT."+stream+".*", func(m *nats.Msg) {
		var req pullRequestPayload
		if err := json.Unmarshal(m.Data, &req); err != nil {
			t.Errorf("Unexpected error: %v", err)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		reqs = append(reqs, req)
	})
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	return func() []pullRequestPayload {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(reqs)
	}
}

// waitForPullRequest returns the i-th recorded pull request. The recording
// subscription may lag behind the messages the request delivers.
func waitForPullRequest(t *testing.T, sent func() []pullRequestPayload, i int) pullRequestPayload {
	t.Helper()
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		if n := len(sent()); n <= i {
			return fmt.Errorf("recorded %d pull requests", n)
		}
		return nil
	})
	return sent()[i]
}

type pullRequestPayload struct {
	Batch     int           `json:"batch"`
	Expires   time.Duration `json:"expires"`
	Heartbeat time.Duration `json:"idle_heartbeat"`
}

// limitedConsumer creates a stream holding numMsgs messages and a consumer on
// it with the given request limits.
func limitedConsumer(t *testing.T, ctx context.Context, js jetstream.JetStream, cfg jetstream.ConsumerConfig, numMsgs int) (jetstream.Stream, jetstream.Consumer) {
	t.Helper()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	cfg.Durable = "cons"
	cfg.AckPolicy = jetstream.AckExplicitPolicy
	c, err := s.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	for range numMsgs {
		if _, err := js.Publish(ctx, "FOO.1", []byte("msg")); err != nil {
			t.Fatalf("Unexpected error during publish: %s", err)
		}
	}
	return s, c
}

type requestLimitTest struct {
	name     string
	limits   jetstream.ConsumerConfig
	batch    jetstream.PullMaxMessages
	maxBytes jetstream.PullMaxBytes
	expiry   jetstream.PullExpiry
}

// requestLimitTests each pass an explicit option which exceeds one of the
// consumer's request limits.
var requestLimitTests = []requestLimitTest{
	{
		name:   "max request batch",
		limits: jetstream.ConsumerConfig{MaxRequestBatch: 5},
		batch:  10,
		expiry: jetstream.PullExpiry(time.Second),
	},
	{
		name:   "max request expires",
		limits: jetstream.ConsumerConfig{MaxRequestExpires: time.Second},
		batch:  10,
		expiry: jetstream.PullExpiry(2 * time.Second),
	},
	{
		name:     "max request max bytes",
		limits:   jetstream.ConsumerConfig{MaxRequestMaxBytes: 1024},
		maxBytes: 4096,
		expiry:   jetstream.PullExpiry(time.Second),
	},
}

func TestPullConsumerConsume(t *testing.T) {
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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

	t.Run("subscribe twice on the same consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := sync.WaitGroup{}
			msgs1, msgs2 := make([]jetstream.Msg, 0), make([]jetstream.Msg, 0)
			l1, err := c.Consume(func(msg jetstream.Msg) {
				msgs1 = append(msgs1, msg)
				wg.Done()
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l1.Stop()
			l2, err := c.Consume(func(msg jetstream.Msg) {
				msgs2 = append(msgs2, msg)
				wg.Done()
				msg.Ack()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l2.Stop()

			wg.Add(len(testMsgs))
			publishTestMsgs(t, js)
			wg.Wait()

			if len(msgs1)+len(msgs2) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs1)+len(msgs2))
			}
			if len(msgs1) == 0 || len(msgs2) == 0 {
				t.Fatalf("Received no messages on one of the subscriptions")
			}
		})
	})

	t.Run("subscribe, cancel subscription, then subscribe again", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := sync.WaitGroup{}
			wg.Add(len(testMsgs))
			msgs := make([]jetstream.Msg, 0)
			l, err := c.Consume(func(msg jetstream.Msg) {
				if err := msg.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			wg.Wait()
			l.Stop()

			time.Sleep(10 * time.Millisecond)
			wg.Add(len(testMsgs))
			l, err = c.Consume(func(msg jetstream.Msg) {
				if err := msg.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()
			publishTestMsgs(t, js)
			wg.Wait()
			if len(msgs) != 2*len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			expectedMsgs := append(testMsgs, testMsgs...)
			for i, msg := range msgs {
				if string(msg.Data()) != expectedMsgs[i] {
					t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
				}
			}
		})
	})

	t.Run("with custom batch size", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullMaxMessages(4))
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

	t.Run("fetch messages one by one", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullMaxMessages(1))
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

	t.Run("remove consumer during consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errs := make(chan error, 10)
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
			defer l.Stop()

			publishTestMsgs(t, js)
			wg.Wait()
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}
			select {
			case err := <-errs:
				if !errors.Is(err, jetstream.ErrConsumerDeleted) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for %v", jetstream.ErrConsumerDeleted)
			}
			publishTestMsgs(t, js)
			time.Sleep(50 * time.Millisecond)
			if len(msgs) != len(testMsgs) {
				t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
			}
		})
	})

	t.Run("with custom max bytes", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			size := deliveredMsgSize(t, js, c, testSubject, []byte("m0"))
			// subscribe to next request subject to verify how many next requests were sent
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}

			publishTestMsgs(t, js)
			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullMaxBytes(2*size))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()

			wg.Wait()
			requestsNum, _, err := sub.Pending()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// each pull fits two messages
			if requestsNum < 3 {
				t.Fatalf("Unexpected number of requests sent; want at least 3; got %d", requestsNum)
			}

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

	t.Run("with auto unsubscribe", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for i := 0; i < 100; i++ {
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
		})
	})

	t.Run("with auto unsubscribe after expiry and reconnect", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 15*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "TEST", Subjects: []string{"test"}})
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatal(err)
			}
			pulls, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.TEST.C")
			if err != nil {
				t.Fatal(err)
			}
			defer pulls.Unsubscribe()
			expectPull := func(want int, wait time.Duration) {
				t.Helper()
				msg, err := pulls.NextMsg(wait)
				if err != nil {
					t.Fatalf("waiting for pull batch %d: %v", want, err)
				}
				var request struct {
					Batch int `json:"batch"`
				}
				if err := json.Unmarshal(msg.Data, &request); err != nil {
					t.Fatal(err)
				}
				if request.Batch != want {
					t.Fatalf("pull batch: got %d, want %d", request.Batch, want)
				}
			}
			publish := func(n int) {
				t.Helper()
				for i := 0; i < n; i++ {
					if _, err := js.Publish(ctx, "test", []byte("msg")); err != nil {
						t.Fatal(err)
					}
				}
			}
			publish(2)
			var received atomic.Int32
			initial := make(chan struct{})
			cc, err := c.Consume(func(msg jetstream.Msg) {
				if err := msg.Ack(); err != nil {
					t.Error(err)
				}
				if received.Add(1) == 2 {
					close(initial)
				}
			}, jetstream.PullMaxMessages(10), jetstream.StopAfter(8), jetstream.PullExpiry(2*time.Second),
				jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
					t.Errorf("Unexpected consume error: %v", err)
					cc.Stop()
				}))
			if err != nil {
				t.Fatal(err)
			}
			closed := cc.Closed()
			defer func() {
				cc.Stop()
				select {
				case <-closed:
				case <-time.After(3 * time.Second):
					t.Error("Consume did not stop")
				}
			}()
			expectPull(8, 3*time.Second)
			select {
			case <-initial:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// Expire both the initial pull and its replacement. Six messages remain.
			expectPull(6, 3*time.Second)
			expectPull(6, 3*time.Second)
			connected := nc.StatusChanged(nats.CONNECTED)
			// Require the reconnect pull before the current two-second pull expires.
			deadline := time.Now().Add(time.Second)
			if err := nc.ForceReconnect(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-connected:
			case <-time.After(time.Until(deadline)):
				t.Fatal("connection did not reconnect")
			}
			expectPull(6, time.Until(deadline))
			publish(6)
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if got := received.Load(); got != 8 {
				t.Fatalf("received %d messages, want 8", got)
			}
		})
	})

	t.Run("with invalid batch size", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			_, err = c.Consume(func(_ jetstream.Msg) {
			}, jetstream.PullMaxMessages(-1))
			if err == nil || !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("with custom expiry", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs := make([]jetstream.Msg, 0)
			wg := &sync.WaitGroup{}
			wg.Add(len(testMsgs))
			l, err := c.Consume(func(msg jetstream.Msg) {
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullExpiry(2*time.Second))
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

	t.Run("with invalid expiry", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			_, err = c.Consume(func(_ jetstream.Msg) {
			}, jetstream.PullExpiry(-1))
			if err == nil || !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("with missing heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// delete consumer to force missing heartbeat error
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}

			errs := make(chan error, 1)
			now := time.Now()
			var elapsed time.Duration
			l, err := c.Consume(func(msg jetstream.Msg) {},
				jetstream.PullHeartbeat(500*time.Millisecond),
				jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
					errs <- err
				}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer l.Stop()

			// if the consumer does not exist, server will return ErrNoResponders
			select {
			case err := <-errs:
				if !errors.Is(err, nats.ErrNoResponders) {
					t.Fatalf("Expected error: %v; got: %v", nats.ErrNoResponders, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for %v", jetstream.ErrNoHeartbeat)
			}

			// after 2*heartbeat interval, we should get ErrNoHeartbeat
			select {
			case err := <-errs:
				if !errors.Is(err, jetstream.ErrNoHeartbeat) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrNoHeartbeat, err)
				}
				elapsed = time.Since(now)
				if elapsed < time.Second || elapsed > 1500*time.Millisecond {
					t.Fatalf("Unexpected elapsed time; want between 1s and 1.5s; got %v", elapsed)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for %v", jetstream.ErrNoHeartbeat)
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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
			// restart the server
			inst.StopServer(t, inst.Servers[0])
			inst.StartServer(t, inst.Servers[0])
			waitForStream(t, js, "foo")
			publishTestMsgs(t, js)
			wg.Wait()
		})
	})

	t.Run("no messages received after stop", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			wg := &sync.WaitGroup{}
			wg.Add(2)
			publishTestMsgs(t, js)
			msgs := make([]jetstream.Msg, 0)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				time.Sleep(80 * time.Millisecond)
				msg.Ack()
				msgs = append(msgs, msg)
				wg.Done()
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
			cc.Stop()
			wg.Wait()
			// wait for some time to make sure no new messages are received
			time.Sleep(100 * time.Millisecond)

			if len(msgs) != 2 {
				t.Fatalf("Unexpected received message count after stop; want 2; got %d", len(msgs))
			}
		})
	})

	t.Run("drain mode", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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

	t.Run("wait for closed after stop", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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
			closed := cc.Closed()

			cc.Stop()

			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for consume to be closed")
			}

			if len(msgs) < 1 || len(msgs) > 3 {
				t.Fatalf("Unexpected received message count after consume closed; want 1-3; got %d", len(msgs))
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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

	t.Run("with max messages and per fetch size limit", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// subscribe to next request subject to verify how many next requests were sent
			// and whether both thresholds work as expected
			sub, err := nc.SubscribeSync(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.foo.%s", c.CachedInfo().Name))
			if err != nil {
				t.Fatalf("Error on subscribe: %v", err)
			}
			defer sub.Unsubscribe()

			wg := &sync.WaitGroup{}
			msgs := make([]jetstream.Msg, 0)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullMaxMessagesWithBytesLimit(10, 1024))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			smallMsg := nats.Msg{
				Subject: "FOO.A",
				Data:    []byte("msg"),
			}
			wg.Add(10)
			// publish 10 small messages
			for i := 0; i < 10; i++ {
				if _, err := js.PublishMsg(ctx, &smallMsg); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			wg.Wait()

			// we should get 2 pull requests
			for range 2 {
				fetchReq, err := sub.NextMsg(100 * time.Millisecond)
				if err != nil {
					t.Fatalf("Error on next msg: %v", err)
				}
				if !bytes.Contains(fetchReq.Data, []byte(`"max_bytes":1024`)) {
					t.Fatalf("Unexpected fetch request: %s", fetchReq.Data)
				}
			}
			// make sure no more requests were sent
			_, err = sub.NextMsg(100 * time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout error; got: %v", err)
			}

			// now publish 10 large messages, almost hitting the limit
			// we need to account for the total message size (which includes js ack reply subject)
			largeMsg := nats.Msg{
				Subject: "FOO.B",
				Data:    make([]byte, 950),
			}
			wg.Add(10)
			for range 10 {
				if _, err := js.PublishMsg(ctx, &largeMsg); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			wg.Wait()

			// we expect 10 pull requests
			for range 10 {
				fetchReq, err := sub.NextMsg(100 * time.Millisecond)
				if err != nil {
					t.Fatalf("Error on next msg: %v", err)
				}
				if !bytes.Contains(fetchReq.Data, []byte(`"max_bytes":1024`)) {
					t.Fatalf("Unexpected fetch request: %s", fetchReq.Data)
				}
			}
			_, err = sub.NextMsg(100 * time.Millisecond)
			if !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout error; got: %v", err)
			}

			cc.Stop()
		})
	})

	t.Run("avoid stall on batch completed status", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := &sync.WaitGroup{}
			msgs := make([]jetstream.Msg, 0)
			// use consume with small max messages and large max bytes
			// to make sure we don't stall on batch completed status
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				msgs = append(msgs, msg)
				wg.Done()
			}, jetstream.PullMaxMessagesWithBytesLimit(2, 1024))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg.Add(10)
			for i := 0; i < 10; i++ {
				if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			wg.Wait()
			cc.Stop()
		})
	})

	t.Run("invalid heartbeat", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// default expiry is 30s, so max heartbeat should be 15s
			_, err = c.Consume(func(_ jetstream.Msg) {
			}, jetstream.PullHeartbeat(20*time.Second))
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})

	t.Run("defaults are capped at consumer request limits", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5, MaxRequestExpires: 5 * time.Second}, 20)
			sent := pullRequests(t, nc, "foo")

			msgs := make(chan jetstream.Msg, 20)
			errs := make(chan error, 100)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				msgs <- msg
			}, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
				errs <- err
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			for i := range 20 {
				select {
				case <-msgs:
				case err := <-errs:
					t.Fatalf("Unexpected error: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatalf("Received %d of 20 messages", i)
				}
			}
			want := pullRequestPayload{Batch: 5, Expires: 5 * time.Second, Heartbeat: 2500 * time.Millisecond}
			if got := waitForPullRequest(t, sent, 0); got != want {
				t.Fatalf("Unexpected pull request; want %+v; got %+v", want, got)
			}
		})
	})

	t.Run("heartbeat is lowered when default expiry is capped", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestExpires: 5 * time.Second}, 1)
			sent := pullRequests(t, nc, "foo")

			msgs := make(chan jetstream.Msg, 1)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msgs <- msg
			}, jetstream.PullHeartbeat(10*time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			select {
			case <-msgs:
			case <-time.After(5 * time.Second):
				t.Fatalf("Timeout waiting for message")
			}
			if got := waitForPullRequest(t, sent, 0).Heartbeat; got != 2500*time.Millisecond {
				t.Fatalf("Unexpected heartbeat: %v", got)
			}
		})
	})

	t.Run("explicit options over the limit are retried until it is raised", func(t *testing.T) {
		for _, test := range requestLimitTests {
			t.Run(test.name, func(t *testing.T) {
				withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
					ctx := newTesterCtx(t, 20*time.Second)
					s, c := limitedConsumer(t, ctx, js, test.limits, 5)
					sent := pullRequests(t, nc, "foo")

					msgs := make(chan jetstream.Msg, 5)
					errs := make(chan error, 100)
					opts := []jetstream.PullConsumeOpt{
						test.expiry,
						jetstream.PullHeartbeat(500 * time.Millisecond),
						jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
							errs <- err
						}),
					}
					if test.maxBytes != 0 {
						opts = append(opts, test.maxBytes)
					} else {
						opts = append(opts, test.batch)
					}
					cc, err := c.Consume(func(msg jetstream.Msg) {
						msg.Ack()
						msgs <- msg
					}, opts...)
					if err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					defer cc.Stop()

					start := time.Now()
					for range 3 {
						select {
						case err := <-errs:
							if !errors.Is(err, jetstream.ErrMaxRequestExceeded) {
								t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMaxRequestExceeded, err)
							}
						case <-time.After(5 * time.Second):
							t.Fatalf("Timeout waiting for error")
						}
					}
					// the pull is retried every 2x heartbeat
					if elapsed := time.Since(start); elapsed < 1500*time.Millisecond {
						t.Fatalf("Retried too fast: %v", elapsed)
					}
					if n := len(sent()); n > 4 {
						t.Fatalf("Too many pull requests: %d", n)
					}

					if _, err := s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					for i := range 5 {
						select {
						case <-msgs:
						case <-time.After(5 * time.Second):
							t.Fatalf("Received %d of 5 messages", i)
						}
					}
				})
			})
		}
	})

	t.Run("max bytes with low max request batch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			_, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{MaxRequestBatch: 5}, 20)
			sent := pullRequests(t, nc, "foo")

			msgs := make(chan jetstream.Msg, 20)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				msgs <- msg
			}, jetstream.PullMaxBytes(1<<20), jetstream.PullThresholdMessages(10))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			for i := range 20 {
				select {
				case <-msgs:
				case <-time.After(5 * time.Second):
					t.Fatalf("Received %d of 20 messages", i)
				}
			}
			// a threshold above the capped batch must not keep pulling once
			// there is nothing left to deliver
			time.Sleep(500 * time.Millisecond)
			n := len(sent())
			time.Sleep(500 * time.Millisecond)
			if m := len(sent()); m != n {
				t.Fatalf("Client kept pulling: %d requests, then %d", n, m)
			}
		})
	})

	t.Run("rejected pull is not retried while messages are buffered", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 20*time.Second)
			s, c := limitedConsumer(t, ctx, js, jetstream.ConsumerConfig{}, 6)
			sent := pullRequests(t, nc, "foo")

			release := make(chan struct{})
			var received atomic.Int32
			cc, err := c.Consume(func(msg jetstream.Msg) {
				// the handler is busy with the 7th message, the rest wait
				if received.Add(1) == 7 {
					<-release
				}
				msg.Ack()
			}, jetstream.PullMaxMessages(10), jetstream.PullThresholdMessages(5), jetstream.PullHeartbeat(500*time.Millisecond), jetstream.PullExpiry(10*time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			waitReceived := func(n int32) {
				t.Helper()
				checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
					if got := received.Load(); got < n {
						return fmt.Errorf("received %d messages", got)
					}
					return nil
				})
			}

			waitReceived(6)
			if _, err := s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cons", AckPolicy: jetstream.AckExplicitPolicy, MaxRequestBatch: 5}); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range 4 {
				if _, err := js.Publish(ctx, "FOO.1", []byte("msg")); err != nil {
					t.Fatalf("Unexpected error during publish: %s", err)
				}
			}
			waitReceived(7)
			before := len(sent())
			time.Sleep(1500 * time.Millisecond)
			if n := len(sent()); n != before {
				t.Fatalf("Pull sent while messages were buffered: %+v", sent())
			}
			unblock()
			waitReceived(10)
		})
	})
}

func TestPullConsumerConsume_WithCluster(t *testing.T) {
	testSubject := "FOO.123"
	testMsgs := []string{"m1", "m2", "m3", "m4", "m5"}
	publishTestMsgs := func(t *testing.T, js jetstream.JetStream) {
		for _, msg := range testMsgs {
			if _, err := js.Publish(context.Background(), testSubject, []byte(msg)); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}
		}
	}

	name := "cluster"
	singleStream := jetstream.StreamConfig{
		Name:     name,
		Replicas: 1,
		Subjects: []string{"FOO.*"},
	}

	streamWithReplicas := jetstream.StreamConfig{
		Name:     name,
		Replicas: 3,
		Subjects: []string{"FOO.*"},
	}

	for _, stream := range []jetstream.StreamConfig{singleStream, streamWithReplicas} {
		t.Run(fmt.Sprintf("num replicas: %d, no options", stream.Replicas), func(t *testing.T) {
			withJSCluster(t, 3, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, _ *testservice.Instance) {
				ctx := newTesterCtx(t, 5*time.Second)
				if _, err := js.CreateStream(ctx, stream); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				s, err := js.Stream(ctx, stream.Name)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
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

		t.Run(fmt.Sprintf("num replicas: %d, subscribe, cancel subscription, then subscribe again", stream.Replicas), func(t *testing.T) {
			withJSCluster(t, 3, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, _ *testservice.Instance) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				if _, err := js.CreateStream(ctx, stream); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				s, err := js.Stream(ctx, stream.Name)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				wg := sync.WaitGroup{}
				wg.Add(len(testMsgs))
				msgs := make([]jetstream.Msg, 0)
				l, err := c.Consume(func(msg jetstream.Msg) {
					if err := msg.Ack(); err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					msgs = append(msgs, msg)
					if len(msgs) == 5 {
						cancel()
					}
					wg.Done()
				})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				publishTestMsgs(t, js)
				wg.Wait()
				l.Stop()

				time.Sleep(10 * time.Millisecond)
				wg.Add(len(testMsgs))
				l, err = c.Consume(func(msg jetstream.Msg) {
					if err := msg.Ack(); err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					msgs = append(msgs, msg)
					wg.Done()
				})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				defer l.Stop()
				publishTestMsgs(t, js)
				wg.Wait()
				if len(msgs) != 2*len(testMsgs) {
					t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
				}
				expectedMsgs := append(testMsgs, testMsgs...)
				for i, msg := range msgs {
					if string(msg.Data()) != expectedMsgs[i] {
						t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
					}
				}
			})
		})

		t.Run(fmt.Sprintf("num replicas: %d, recover consume after server restart", stream.Replicas), func(t *testing.T) {
			withJSCluster(t, 3, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
				ctx := newTesterCtx(t, 20*time.Second)
				if _, err := js.CreateStream(ctx, stream); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				s, err := js.Stream(ctx, streamWithReplicas.Name)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, InactiveThreshold: 10 * time.Second})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				wg := sync.WaitGroup{}
				wg.Add(len(testMsgs))
				msgs := make([]jetstream.Msg, 0)
				l, err := c.Consume(func(msg jetstream.Msg) {
					if err := msg.Ack(); err != nil {
						t.Fatalf("Unexpected error: %v", err)
					}
					msgs = append(msgs, msg)
					wg.Done()
				}, jetstream.PullExpiry(1*time.Second), jetstream.PullHeartbeat(500*time.Millisecond))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				defer l.Stop()

				publishTestMsgs(t, js)
				wg.Wait()

				time.Sleep(10 * time.Millisecond)
				inst.StopServer(t, inst.Servers[0])
				inst.StopServer(t, inst.Servers[1])
				inst.StartServer(t, inst.Servers[0])
				inst.StartServer(t, inst.Servers[1])
				wg.Add(len(testMsgs))

				waitForStream(t, js, stream.Name)
				publishTestMsgs(t, js)
				wg.Wait()
				if len(msgs) != 2*len(testMsgs) {
					t.Fatalf("Unexpected received message count; want %d; got %d", len(testMsgs), len(msgs))
				}
				expectedMsgs := append(testMsgs, testMsgs...)
				for i, msg := range msgs {
					if string(msg.Data()) != expectedMsgs[i] {
						t.Fatalf("Invalid msg on index %d; expected: %s; got: %s", i, testMsgs[i], string(msg.Data()))
					}
				}
			})
		})
	}
}

func TestPullConsumerNext(t *testing.T) {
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
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			publishTestMsgs(t, js)
			msgs := make([]jetstream.Msg, 0)

			var i int
			for i := 0; i < len(testMsgs); i++ {
				msg, err := c.Next()
				if err != nil {
					t.Fatalf("Error fetching message: %s", err)
				}
				msgs = append(msgs, msg)
			}
			if len(testMsgs) != len(msgs) {
				t.Fatalf("Invalid number of messages received; want: %d; got: %d", len(testMsgs), i)
			}
		})
	})

	t.Run("delete consumer while waiting for message", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			time.AfterFunc(100*time.Millisecond, func() {
				if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
					t.Fatalf("Error deleting consumer: %s", err)
				}
			})

			if _, err := c.Next(); !errors.Is(err, jetstream.ErrConsumerDeleted) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerDeleted, err)
			}
			time.Sleep(100 * time.Millisecond)
		})
	})

	t.Run("with custom timeout", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if _, err := c.Next(jetstream.FetchMaxWait(50 * time.Millisecond)); !errors.Is(err, nats.ErrTimeout) {
				t.Fatalf("Expected timeout; got: %s", err)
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
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Next(jetstream.FetchMaxBytes(1000)); !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected error: %v; got: %v", jetstream.ErrInvalidOption, err)
			}
		})
	})
}

func TestPullConsumerMessagesNextWithTimeout(t *testing.T) {
	t.Run("with timeout option", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			// no msgs yet, should timeout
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

	t.Run("with context option", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			s, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(context.Background(), jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			// context timeout
			ctx1, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel2()

			start := time.Now()
			_, err = msgs.Next(jetstream.NextContext(ctx1))
			elapsed := time.Since(start)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Expected context deadline exceeded error; got: %v", err)
			}
			if elapsed < 100*time.Millisecond || elapsed > 200*time.Millisecond {
				t.Fatalf("Context timeout not respected; elapsed: %v", elapsed)
			}

			// cancel context before calling Next
			ctx2, cancel3 := context.WithCancel(context.Background())
			cancel3()
			_, err = msgs.Next(jetstream.NextContext(ctx2))
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Expected context canceled error; got: %v", err)
			}

			// Publish a message and verify it can be fetched
			if _, err := js.Publish(context.Background(), "FOO.A", []byte("msg1")); err != nil {
				t.Fatalf("Unexpected error during publish: %s", err)
			}

			ctx3, cancel4 := context.WithTimeout(context.Background(), time.Second)
			defer cancel4()
			msg, err := msgs.Next(jetstream.NextContext(ctx3))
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
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := c.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			// Test that providing both NextMaxWait and NextContext returns an error
			testCtx, testCancel := context.WithTimeout(context.Background(), time.Second)
			defer testCancel()

			_, err = msgs.Next(jetstream.NextMaxWait(500*time.Millisecond), jetstream.NextContext(testCtx))
			if err == nil {
				t.Fatal("Expected error when providing both NextMaxWait and NextContext")
			}
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected ErrInvalidOption, got: %v", err)
			}
			if !errors.Is(err, jetstream.ErrInvalidOption) {
				t.Fatalf("Expected specific error message, got: %v", err)
			}
		})
	})
}

func TestPullConsumerConnectionClosed(t *testing.T) {
	t.Run("messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name:     "test-stream",
				Subjects: []string{"test.>"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
				Name: "test-consumer",
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgs, err := consumer.Messages()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errC := make(chan error, 1)

			go func() {
				_, err := msgs.Next()
				errC <- err
			}()

			time.Sleep(100 * time.Millisecond)
			nc.Close()

			select {
			case err := <-errC:
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					t.Fatalf("Expected error to contain ErrMsgIteratorClosed, got: %v", err)
				}
				if !errors.Is(err, jetstream.ErrConnectionClosed) {
					t.Fatalf("Expected error to contain ErrConnectionClosed, got: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Next() hung indefinitely after connection closed")
			}
		})
	})

	t.Run("consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name:     "test-stream",
				Subjects: []string{"test.>"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
				Name: "test-consumer",
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errC := make(chan error, 1)

			consumeCtx, err := consumer.Consume(func(msg jetstream.Msg) {
			}, jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
				errC <- err
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer consumeCtx.Stop()

			time.Sleep(100 * time.Millisecond)
			nc.Close()

			select {
			case err := <-errC:
				if !errors.Is(err, jetstream.ErrConnectionClosed) {
					t.Fatalf("Expected ErrConnectionClosed, got: %v", err)
				}
				select {
				case <-consumeCtx.Closed():
				case <-time.After(3 * time.Second):
					t.Fatal("Received error but Consume context was not closed")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Consume did not return error after connection closed")
			}
		})
	})
}

func TestPullConsumerMessagesReleasedOnConnectionClosed(t *testing.T) {
	// Once Next has reported that the iterator was closed because the
	// connection was closed, the goroutines backing the iterator must
	// exit without the user calling Stop or Drain.
	withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 5*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		// iteratorGoroutines counts the goroutines started by Messages:
		// pullMessages and the connection status watcher.
		iteratorGoroutines := func() int {
			buf := make([]byte, 1<<20)
			for {
				n := runtime.Stack(buf, true)
				if n < len(buf) {
					buf = buf[:n]
					break
				}
				buf = make([]byte, 2*len(buf))
			}
			var count int
			for _, g := range strings.Split(string(buf), "\n\n") {
				if strings.Contains(g, "created by github.com/nats-io/nats.go/jetstream.(*pullConsumer).Messages") {
					count++
				}
			}
			return count
		}
		before := iteratorGoroutines()

		it, err := c.Messages()
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if got := iteratorGoroutines(); got != before+2 {
			t.Fatalf("Expected 2 iterator goroutines; got: %d", got-before)
		}

		nc.Close()
		_, err = it.Next()
		if !errors.Is(err, jetstream.ErrMsgIteratorClosed) || !errors.Is(err, jetstream.ErrConnectionClosed) {
			t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConnectionClosed, err)
		}

		checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
			if got := iteratorGoroutines(); got != before {
				return fmt.Errorf("Expected iterator goroutines to exit; %d still running", got-before)
			}
			return nil
		})
	})
}

func TestConsumeErrHandlerNoDeadlock(t *testing.T) {
	t.Run("error handler from background goroutine", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			ctx := context.Background()
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name:     "TEST",
				Subjects: []string{"FOO.>"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy: jetstream.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			errHandlerDone := make(chan struct{}, 1)
			l, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
			}, jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
				// Closed() acquires the lock
				cc.Closed()
				errHandlerDone <- struct{}{}
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Closing the connection sends ErrConnectionClosed through
			// sub.errs
			nc.Close()

			select {
			case <-errHandlerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Deadlock: ErrHandler did not complete")
			}

			done := make(chan struct{})
			go func() {
				l.Stop()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Deadlock: Stop() blocked")
			}
		})
	})

	t.Run("error handler from status message", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := context.Background()
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name:     "TEST",
				Subjects: []string{"FOO.>"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				AckPolicy: jetstream.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Publish a message and wait for it to be consumed, ensuring
			if _, err := js.Publish(ctx, "FOO.test", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			msgReceived := make(chan struct{}, 1)
			errHandlerDone := make(chan struct{}, 1)
			l, err := c.Consume(func(msg jetstream.Msg) {
				msg.Ack()
				select {
				case msgReceived <- struct{}{}:
				default:
				}
			}, jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
				cc.Closed()
				errHandlerDone <- struct{}{}
			}))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			select {
			case <-msgReceived:
			case <-time.After(5 * time.Second):
				t.Fatal("Timed out waiting for message")
			}

			// Deleting the consumer triggers a 409 status message
			// processed by handleStatusMsg in the internalHandler path.
			if err := s.DeleteConsumer(ctx, c.CachedInfo().Name); err != nil {
				t.Fatalf("Error deleting consumer: %s", err)
			}

			select {
			case <-errHandlerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Deadlock: ErrHandler did not complete")
			}

			done := make(chan struct{})
			go func() {
				l.Stop()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Deadlock: Stop() blocked")
			}
		})
	})
}

func TestPullConsumerDrainWithBufferedMessages(t *testing.T) {
	// While draining, messages already buffered on the client are still
	// delivered, and with a threshold just below max messages every second
	// one queues the next pull request. Nothing reads those requests any
	// more, which must not block the handler or Next.
	const numMsgs = 10
	setup := func(t *testing.T, js jetstream.JetStream) jetstream.Consumer {
		t.Helper()
		ctx := newTesterCtx(t, 5*time.Second)
		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		for i := 0; i < numMsgs; i++ {
			if _, err := js.Publish(ctx, "FOO.A", []byte("msg")); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}
		return c
	}

	t.Run("consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			c := setup(t, js)

			firstMsg := make(chan struct{})
			drained := make(chan struct{})
			var received atomic.Int32
			cc, err := c.Consume(func(msg jetstream.Msg) {
				if received.Add(1) == 1 {
					close(firstMsg)
					<-drained
				}
			}, jetstream.PullMaxMessages(numMsgs), jetstream.PullThresholdMessages(numMsgs-1))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			<-firstMsg
			// let the rest of the batch reach the client
			time.Sleep(100 * time.Millisecond)
			cc.Drain()
			close(drained)

			closed := make(chan struct{})
			go func() {
				<-cc.Closed()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatalf("Consume did not finish draining; received %d messages", received.Load())
			}
			if got := received.Load(); got != numMsgs {
				t.Fatalf("Expected %d messages delivered while draining; got: %d", numMsgs, got)
			}
		})
	})

	t.Run("messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
			c := setup(t, js)

			it, err := c.Messages(jetstream.PullMaxMessages(numMsgs), jetstream.PullThresholdMessages(numMsgs-1))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if _, err := it.Next(); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// let the rest of the batch reach the client
			time.Sleep(100 * time.Millisecond)
			it.Drain()

			received := 1
			done := make(chan error, 1)
			go func() {
				for {
					if _, err := it.Next(); err != nil {
						done <- err
						return
					}
					received++
				}
			}()
			select {
			case err := <-done:
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrMsgIteratorClosed, err)
				}
				if received != numMsgs {
					t.Fatalf("Expected %d messages delivered while draining; got: %d", numMsgs, received)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Next blocked while draining")
			}
		})
	})
}

func TestPullConsumerMaxReconnectsExceeded(t *testing.T) {
	t.Run("messages", func(t *testing.T) {
		c := newTester(t)
		inst := c.CreateServer(t, true)
		t.Cleanup(func() { inst.Destroy(t) })

		nc := dialInstance(t, inst,
			nats.MaxReconnects(3),
			nats.ReconnectWait(100*time.Millisecond),
		)

		ctx := newTesterCtx(t, 5*time.Second)
		js := newJetStream(t, nc)

		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "test-stream",
			Subjects: []string{"test.>"},
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Name: "test-consumer",
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		msgs, err := consumer.Messages()
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		errC := make(chan error, 1)

		go func() {
			_, err := msgs.Next()
			errC <- err
		}()

		time.Sleep(100 * time.Millisecond)
		inst.StopServer(t, inst.Servers[0])

		select {
		case err := <-errC:
			if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				t.Fatalf("Expected error to contain ErrMsgIteratorClosed, got: %v", err)
			}
			if !errors.Is(err, jetstream.ErrConnectionClosed) {
				t.Fatalf("Expected error to contain ErrConnectionClosed, got: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("Next() hung after reconnection attempts exhausted")
		}
	})

	t.Run("consume", func(t *testing.T) {
		c := newTester(t)
		inst := c.CreateServer(t, true)
		t.Cleanup(func() { inst.Destroy(t) })

		nc := dialInstance(t, inst,
			nats.MaxReconnects(3),
			nats.ReconnectWait(100*time.Millisecond),
		)

		ctx := newTesterCtx(t, 5*time.Second)
		js := newJetStream(t, nc)

		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "test-stream",
			Subjects: []string{"test.>"},
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Name: "test-consumer",
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		errC := make(chan error, 1)

		consumeCtx, err := consumer.Consume(func(msg jetstream.Msg) {
		}, jetstream.ConsumeErrHandler(func(cc jetstream.ConsumeContext, err error) {
			errC <- err
		}))
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer consumeCtx.Stop()

		time.Sleep(100 * time.Millisecond)
		inst.StopServer(t, inst.Servers[0])

		// first, we should receive Server Shutdown error form server
		select {
		case err := <-errC:
			if !errors.Is(err, jetstream.ErrServerShutdown) {
				t.Fatalf("Expected error to contain ErrServerShutdown, got: %v", err)
			}
			// consume context should not be closed yet because client tries to reconnect
			select {
			case <-consumeCtx.Closed():
				t.Fatalf("Consume context should not be closed after server shutdown error")
			case <-time.After(100 * time.Millisecond):
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Consume did not return error after server shutdown")
		}

		// now we should receive connection closed error after all reconnection attempts exhausted
		// and consume context should be closed
		select {
		case err := <-errC:
			if !errors.Is(err, jetstream.ErrConnectionClosed) {
				t.Fatalf("Expected ErrConnectionClosed, got: %v", err)
			}
			select {
			case <-consumeCtx.Closed():
			case <-time.After(3 * time.Second):
				t.Fatal("Received error but Consume context was not closed")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Consume did not return error after connection closed")
		}

	})
}

func TestPullConsumerFetchDelayedReader(t *testing.T) {
	const count = 3000
	for _, fetch := range []struct {
		name  string
		fetch func(jetstream.Consumer) (jetstream.MessageBatch, error)
	}{
		{"bytes", func(c jetstream.Consumer) (jetstream.MessageBatch, error) {
			return c.FetchBytes(512<<10, jetstream.FetchMaxWait(time.Second))
		}},
		{"messages", func(c jetstream.Consumer) (jetstream.MessageBatch, error) {
			return c.Fetch(count, jetstream.FetchMaxWait(2*time.Second))
		}},
		{"messages and bytes", func(c jetstream.Consumer) (jetstream.MessageBatch, error) {
			return c.Fetch(count, jetstream.FetchMaxBytes(4<<20), jetstream.FetchMaxWait(2*time.Second))
		}},
		{"no wait", func(c jetstream.Consumer) (jetstream.MessageBatch, error) {
			return c.FetchNoWait(count + 1)
		}},
	} {
		t.Run(fetch.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
				ctx := newTesterCtx(t, 5*time.Second)
				stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}})
				if err != nil {
					t.Fatal(err)
				}
				consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: -1})
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < count; i++ {
					if _, err := js.Publish(ctx, "FOO", []byte(fmt.Sprintf("msg-%d", i))); err != nil {
						t.Fatal(err)
					}
				}
				subscriptions := nc.NumSubscriptions()
				batch, err := fetch.fetch(consumer)
				if err != nil {
					t.Fatal(err)
				}
				// Let the server deliver the entire batch before reading. Buffering
				// must not discard messages or impose a smaller message-count limit.
				checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
					info, err := consumer.Info(ctx)
					if err != nil {
						return err
					}
					if info.Delivered.Consumer != count {
						return fmt.Errorf("Expected %d delivered messages; got %d", count, info.Delivered.Consumer)
					}
					return nil
				})
				// Completion must release the fetch subscription without a reader.
				checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
					if nc.NumSubscriptions() != subscriptions {
						return fmt.Errorf("Fetch subscription was not released")
					}
					return nil
				})
				received := 0
				for msg := range batch.Messages() {
					if got, want := string(msg.Data()), fmt.Sprintf("msg-%d", received); got != want {
						t.Fatalf("Expected %q; got %q", want, got)
					}
					if err := msg.Ack(); err != nil {
						t.Fatal(err)
					}
					received++
				}
				if err := batch.Error(); err != nil {
					t.Fatal(err)
				}
				if received != count {
					t.Fatalf("Expected %d messages; got %d", count, received)
				}
			})
		})
	}
}

func TestPullConsumerFetchBytesCancelBuffered(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 15*time.Second)
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}})
		if err != nil {
			t.Fatal(err)
		}
		consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy})
		if err != nil {
			t.Fatal(err)
		}
		const count = 3000
		for i := 0; i < count; i++ {
			if _, err := js.Publish(ctx, "FOO", []byte(fmt.Sprintf("msg-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
		subscriptions := nc.NumSubscriptions()
		fetchCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		batch, err := consumer.FetchBytes(4<<20, jetstream.FetchContext(fetchCtx))
		if err != nil {
			t.Fatal(err)
		}
		checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
			info, err := consumer.Info(ctx)
			if err != nil {
				return err
			}
			if info.Delivered.Consumer != count {
				return fmt.Errorf("Expected %d delivered messages; got %d", count, info.Delivered.Consumer)
			}
			return nil
		})
		cancel()
		received := 0
		for {
			select {
			case msg, ok := <-batch.Messages():
				if !ok {
					if !errors.Is(batch.Error(), context.Canceled) {
						t.Fatalf("Expected context cancellation; got %v", batch.Error())
					}
					if received == 0 {
						t.Fatal("Expected buffered messages after cancellation")
					}
					checkFor(t, time.Second, 10*time.Millisecond, func() error {
						if nc.NumSubscriptions() != subscriptions {
							return fmt.Errorf("Fetch subscription was not released")
						}
						return nil
					})
					return
				}
				if got, want := string(msg.Data()), fmt.Sprintf("msg-%d", received); got != want {
					t.Fatalf("Expected %q; got %q", want, got)
				}
				received++
			case <-ctx.Done():
				t.Fatal("Fetch did not close after cancellation")
			}
		}
	})
}

// consumerLostTest runs a client against a server that can lose its
// JetStream state. The client's reconnects are held back until ready is
// closed, so the test decides what exists when the client is back.
type consumerLostTest struct {
	inst      *testservice.Instance
	ready     chan struct{}
	js        jetstream.JetStream
	streamCfg jetstream.StreamConfig
	consCfg   jetstream.ConsumerConfig
	cons      jetstream.Consumer
}

func setupConsumerLostTest(t *testing.T) *consumerLostTest {
	t.Helper()
	inst := newTester(t).CreateServer(t, true)
	t.Cleanup(func() { inst.Destroy(t) })

	ready := make(chan struct{})
	nc := dialInstance(t, inst,
		nats.MaxReconnects(-1),
		nats.CustomReconnectDelay(func(int) time.Duration {
			<-ready
			return 0
		}),
	)
	js := newJetStream(t, nc)
	ctx := newTesterCtx(t, 10*time.Second)

	tc := &consumerLostTest{
		inst:      inst,
		ready:     ready,
		js:        js,
		streamCfg: jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}},
		consCfg:   jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy},
	}
	stream, err := js.CreateStream(ctx, tc.streamCfg)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	tc.cons, err = stream.CreateOrUpdateConsumer(ctx, tc.consCfg)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	return tc
}

// restart restarts the server on an empty store directory, so streams and
// consumers are gone. With recreateStream, the stream is created again. The
// client stays disconnected until tc.ready is closed. It returns a new
// connection to the server.
func (tc *consumerLostTest) restart(t *testing.T, recreateStream bool) *nats.Conn {
	t.Helper()
	srv := tc.inst.Servers[0]
	tc.inst.StopServer(t, srv)
	tc.inst.UpdateServer(t, srv, testservice.WithJetStream(`store_dir: "{{.StoreDir}}/wiped"`))
	tc.inst.StartServer(t, srv)
	nc := dialInstance(t, tc.inst)
	if recreateStream {
		if _, err := newJetStream(t, nc).CreateStream(newTesterCtx(t, 10*time.Second), tc.streamCfg); err != nil {
			t.Fatalf("Unexpected error recreating stream: %v", err)
		}
	}
	return nc
}

// wipe is restart followed by letting the client reconnect. It returns a
// JetStream on a new connection.
func (tc *consumerLostTest) wipe(t *testing.T, recreateStream bool) jetstream.JetStream {
	t.Helper()
	nc := tc.restart(t, recreateStream)
	close(tc.ready)
	return newJetStream(t, nc)
}

// recreateConsumer creates the consumer again under the same name and
// publishes a message for it.
func (tc *consumerLostTest) recreateConsumer(t *testing.T, admin jetstream.JetStream) {
	t.Helper()
	ctx := newTesterCtx(t, 10*time.Second)
	if _, err := admin.CreateOrUpdateConsumer(ctx, tc.streamCfg.Name, tc.consCfg); err != nil {
		t.Fatalf("Unexpected error recreating consumer: %v", err)
	}
	if _, err := admin.Publish(ctx, "orders.1", []byte("back")); err != nil {
		t.Fatalf("Unexpected error publishing: %v", err)
	}
}

// waitForErr waits for want on errs, failing if Consume closes first. It
// returns the errors received before want.
func waitForErr(t *testing.T, errs <-chan error, closed <-chan struct{}, want error) []error {
	t.Helper()
	var before []error
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-errs:
			if errors.Is(err, want) {
				return before
			}
			before = append(before, err)
		case <-closed:
			t.Fatalf("Consume closed before reporting %v; errors seen: %v", want, before)
		case <-deadline:
			t.Fatalf("Timeout waiting for %v; errors seen: %v", want, before)
		}
	}
}

func TestPullConsumerConsumeMissingResource(t *testing.T) {
	consume := func(t *testing.T, tc *consumerLostTest, msgs chan<- jetstream.Msg, opts ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, <-chan error) {
		t.Helper()
		errs := make(chan error, 100)
		opts = append(opts,
			jetstream.PullHeartbeat(500*time.Millisecond),
			jetstream.PullExpiry(2*time.Second),
			jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
				select {
				case errs <- err:
				default:
				}
			}),
		)
		cc, err := tc.cons.Consume(func(msg jetstream.Msg) {
			_ = msg.Ack()
			msgs <- msg
		}, opts...)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		t.Cleanup(cc.Stop)
		return cc, errs
	}

	t.Run("reports and recovers when the consumer is recreated", func(t *testing.T) {
		tc := setupConsumerLostTest(t)
		msgs := make(chan jetstream.Msg, 10)
		cc, errs := consume(t, tc, msgs)

		admin := tc.wipe(t, true)
		before := waitForErr(t, errs, cc.Closed(), jetstream.ErrConsumerNotFound)
		if !slices.ContainsFunc(before, func(err error) bool { return errors.Is(err, nats.ErrNoResponders) }) {
			t.Fatalf("Expected ErrNoResponders before ErrConsumerNotFound, got: %v", before)
		}

		tc.recreateConsumer(t, admin)
		select {
		case msg := <-msgs:
			if string(msg.Data()) != "back" {
				t.Fatalf("Unexpected message: %q", msg.Data())
			}
		case <-cc.Closed():
			t.Fatalf("Consume closed after the consumer was recreated")
		case <-time.After(10 * time.Second):
			t.Fatalf("No message after the consumer was recreated")
		}
	})

	t.Run("reports a missing stream", func(t *testing.T) {
		tc := setupConsumerLostTest(t)
		cc, errs := consume(t, tc, make(chan jetstream.Msg, 10))

		tc.wipe(t, false)
		waitForErr(t, errs, cc.Closed(), jetstream.ErrStreamNotFound)
		select {
		case <-cc.Closed():
			t.Fatalf("Consume closed without AbortOnMissingResource")
		case <-time.After(time.Second):
		}
	})

	t.Run("stops with AbortOnMissingResource", func(t *testing.T) {
		for _, recreateStream := range []bool{true, false} {
			name, want := "consumer", jetstream.ErrConsumerNotFound
			if !recreateStream {
				name, want = "stream", jetstream.ErrStreamNotFound
			}
			t.Run(name, func(t *testing.T) {
				tc := setupConsumerLostTest(t)
				cc, errs := consume(t, tc, make(chan jetstream.Msg, 10), jetstream.AbortOnMissingResource())

				tc.wipe(t, recreateStream)
				waitForErr(t, errs, nil, want)
				select {
				case <-cc.Closed():
				case <-time.After(5 * time.Second):
					t.Fatalf("Consume did not stop after reporting %v", want)
				}
			})
		}
	})
}

func TestPullConsumerMessagesMissingResource(t *testing.T) {
	messages := func(t *testing.T, tc *consumerLostTest, opts ...jetstream.PullMessagesOpt) jetstream.MessagesContext {
		t.Helper()
		opts = append(opts,
			jetstream.PullHeartbeat(500*time.Millisecond),
			jetstream.PullExpiry(2*time.Second),
			jetstream.WithMessagesErrOnMissingHeartbeat(false),
		)
		it, err := tc.cons.Messages(opts...)
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		t.Cleanup(it.Stop)
		return it
	}

	t.Run("reports and recovers when the consumer is recreated", func(t *testing.T) {
		tc := setupConsumerLostTest(t)
		it := messages(t, tc)

		admin := tc.wipe(t, true)
		if _, err := it.Next(jetstream.NextMaxWait(10 * time.Second)); !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("Expected ErrConsumerNotFound, got: %v", err)
		}

		tc.recreateConsumer(t, admin)
		msg, err := it.Next(jetstream.NextMaxWait(10 * time.Second))
		if err != nil {
			t.Fatalf("Unexpected error after the consumer was recreated: %v", err)
		}
		if string(msg.Data()) != "back" {
			t.Fatalf("Unexpected message: %q", msg.Data())
		}
	})

	t.Run("reports a missing stream", func(t *testing.T) {
		tc := setupConsumerLostTest(t)
		it := messages(t, tc)

		tc.wipe(t, false)
		if _, err := it.Next(jetstream.NextMaxWait(10 * time.Second)); !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatalf("Expected ErrStreamNotFound, got: %v", err)
		}
		if _, err := it.Next(jetstream.NextMaxWait(100 * time.Millisecond)); errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			t.Fatalf("Iterator closed without AbortOnMissingResource")
		}
	})

	t.Run("stops with AbortOnMissingResource", func(t *testing.T) {
		tc := setupConsumerLostTest(t)
		it := messages(t, tc, jetstream.AbortOnMissingResource())

		tc.wipe(t, true)
		if _, err := it.Next(jetstream.NextMaxWait(10 * time.Second)); !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("Expected ErrConsumerNotFound, got: %v", err)
		}
		if _, err := it.Next(); !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			t.Fatalf("Expected ErrMsgIteratorClosed, got: %v", err)
		}
	})
}

func TestOrderedConsumerMissingResource(t *testing.T) {
	t.Run("rejects AbortOnMissingResource", func(t *testing.T) {
		inst := newTester(t).CreateServer(t, true)
		t.Cleanup(func() { inst.Destroy(t) })
		js := newJetStream(t, dialInstance(t, inst))
		ctx := newTesterCtx(t, 10*time.Second)

		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if _, err := cons.Consume(func(jetstream.Msg) {}, jetstream.AbortOnMissingResource()); !errors.Is(err, jetstream.ErrInvalidOption) {
			t.Fatalf("Expected ErrInvalidOption from Consume, got: %v", err)
		}
		// An ordered consumer is tied to one consumption mode, so use a new one.
		cons, err = stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if _, err := cons.Messages(jetstream.AbortOnMissingResource()); !errors.Is(err, jetstream.ErrInvalidOption) {
			t.Fatalf("Expected ErrInvalidOption from Messages, got: %v", err)
		}
	})

	// The ordered consumer replaces its consumer itself, so its inner
	// subscriptions must not send consumer info requests on a 503.
	for _, mode := range []string{"Consume", "Messages"} {
		t.Run("runs no check with "+mode, func(t *testing.T) {
			inst := newTester(t).CreateServer(t, true)
			t.Cleanup(func() { inst.Destroy(t) })
			js := newJetStream(t, dialInstance(t, inst))
			ctx := newTesterCtx(t, 10*time.Second)
			if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}}); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cons, err := js.OrderedConsumer(ctx, "ORDERS", jetstream.OrderedConsumerConfig{})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			watcher := dialInstance(t, inst)
			pulls := watchPulls(t, watcher)
			infoReqs := watchInfo(t, watcher)

			if mode == "Consume" {
				cc, err := cons.Consume(func(jetstream.Msg) {},
					jetstream.PullHeartbeat(time.Second),
					jetstream.ConsumeErrHandler(func(jetstream.ConsumeContext, error) {}))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				t.Cleanup(cc.Stop)
			} else {
				it, err := cons.Messages(jetstream.PullHeartbeat(time.Second))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				t.Cleanup(it.Stop)
				go func() {
					for {
						_, err := it.Next()
						if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
							return
						}
						if err != nil {
							time.Sleep(100 * time.Millisecond)
						}
					}
				}()
			}

			sendStatuses(t, watcher, nextPull(t, pulls), "503", "503")
			time.Sleep(1500 * time.Millisecond)
			if n, _, _ := infoReqs.Pending(); n != 0 {
				t.Fatalf("Expected no consumer info requests, got %d", n)
			}
		})
	}
}

// watchPulls subscribes to the pull requests of stream ORDERS.
func watchPulls(t *testing.T, nc *nats.Conn) *nats.Subscription {
	t.Helper()
	pulls, err := nc.SubscribeSync("$JS.API.CONSUMER.MSG.NEXT.ORDERS.>")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	return pulls
}

// watchInfo subscribes to the consumer info requests of stream ORDERS.
func watchInfo(t *testing.T, nc *nats.Conn) *nats.Subscription {
	t.Helper()
	infoReqs, err := nc.SubscribeSync("$JS.API.CONSUMER.INFO.ORDERS.>")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	return infoReqs
}

// nextPull waits for a pull request and returns its reply subject.
func nextPull(t *testing.T, pulls *nats.Subscription) string {
	t.Helper()
	pull, err := pulls.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("No pull request: %v", err)
	}
	return pull.Reply
}

// sendStatuses sends a status message with each of the given codes to a
// pull request inbox, 10ms apart, as anything that can publish there could:
// "503" is no responders, "100" an idle heartbeat.
func sendStatuses(t *testing.T, nc *nats.Conn, inbox string, codes ...string) {
	t.Helper()
	for _, code := range codes {
		status := &nats.Msg{Subject: inbox, Header: nats.Header{"Status": []string{code}}}
		if err := nc.PublishMsg(status); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
}

// TestPullConsumerResourceCheckTrigger checks when 503s lead to a consumer
// info request. The test subscribes to the pull requests itself, so the
// server never answers one with a 503, and its consumer is deleted before
// consumption starts, so nothing else arrives: the only statuses the
// subscription gets are the ones the test sends.
func TestPullConsumerResourceCheckTrigger(t *testing.T) {
	const hb = time.Second

	type setup struct {
		watcher  *nats.Conn
		inbox    string
		infoReqs *nats.Subscription
		closed   <-chan struct{}
	}
	start := func(t *testing.T, mode string, withHandler bool, opts ...jetstream.PullConsumeOpt) setup {
		t.Helper()
		inst := newTester(t).CreateServer(t, true)
		t.Cleanup(func() { inst.Destroy(t) })
		js := newJetStream(t, dialInstance(t, inst))
		ctx := newTesterCtx(t, 10*time.Second)
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker"})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		if err := stream.DeleteConsumer(ctx, "worker"); err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		watcher := dialInstance(t, inst)
		pulls := watchPulls(t, watcher)
		infoReqs := watchInfo(t, watcher)

		closed := make(chan struct{})
		if mode == "Consume" {
			opts = append(opts, jetstream.PullHeartbeat(hb), jetstream.PullExpiry(3*hb))
			if withHandler {
				opts = append(opts, jetstream.ConsumeErrHandler(func(jetstream.ConsumeContext, error) {}))
			}
			cc, err := cons.Consume(func(jetstream.Msg) {}, opts...)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			t.Cleanup(cc.Stop)
			go func() {
				<-cc.Closed()
				close(closed)
			}()
		} else {
			it, err := cons.Messages(jetstream.PullHeartbeat(hb), jetstream.PullExpiry(3*hb),
				jetstream.WithMessagesErrOnMissingHeartbeat(false))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			t.Cleanup(it.Stop)
			go func() {
				defer close(closed)
				for {
					if _, err := it.Next(); errors.Is(err, jetstream.ErrMsgIteratorClosed) {
						return
					}
				}
			}()
		}
		return setup{watcher, nextPull(t, pulls), infoReqs, closed}
	}
	// noInfoFor fails if a consumer info request arrives within d. A check
	// sends its request within one heartbeat interval.
	noInfoFor := func(t *testing.T, s setup, d time.Duration) {
		t.Helper()
		if msg, err := s.infoReqs.NextMsg(d); err == nil {
			t.Fatalf("Unexpected consumer info request on %s", msg.Subject)
		}
	}

	for _, mode := range []string{"Consume", "Messages"} {
		t.Run(mode, func(t *testing.T) {
			t.Run("one 503 starts no check", func(t *testing.T) {
				s := start(t, mode, true)
				sendStatuses(t, s.watcher, s.inbox, "503")
				noInfoFor(t, s, 3*hb/2)
			})

			t.Run("a message resets the count", func(t *testing.T) {
				s := start(t, mode, true)
				sendStatuses(t, s.watcher, s.inbox, "503", "100", "503")
				noInfoFor(t, s, 3*hb/2)
			})

			t.Run("two 503s in a row start one check", func(t *testing.T) {
				s := start(t, mode, true)
				// 20 503s within 200ms: the second one starts the check, the
				// rest find it running or finished less than a heartbeat
				// interval ago.
				sendStatuses(t, s.watcher, s.inbox, slices.Repeat([]string{"503"}, 20)...)
				if _, err := s.infoReqs.NextMsg(hb + 500*time.Millisecond); err != nil {
					t.Fatalf("No consumer info request within one heartbeat interval: %v", err)
				}
				// Once this check has ended, the next one still waits a
				// heartbeat interval.
				time.Sleep(100 * time.Millisecond)
				sendStatuses(t, s.watcher, s.inbox, "503", "503")
				noInfoFor(t, s, hb-200*time.Millisecond)
			})
		})
	}

	t.Run("Consume without an error handler starts no check", func(t *testing.T) {
		s := start(t, "Consume", false)
		sendStatuses(t, s.watcher, s.inbox, "503", "503")
		noInfoFor(t, s, 3*hb/2)
	})

	t.Run("Consume without an error handler stops with AbortOnMissingResource", func(t *testing.T) {
		s := start(t, "Consume", false, jetstream.AbortOnMissingResource())
		sendStatuses(t, s.watcher, s.inbox, "503", "503")
		select {
		case <-s.closed:
		case <-time.After(hb + 2*time.Second):
			t.Fatalf("Consume did not stop")
		}
	})
}

// pullHoldDialer blocks the write of the nth pull request once the request
// has been sent to the server.
type pullHoldDialer struct {
	nth     int32
	pulls   atomic.Int32
	held    chan struct{}
	release chan struct{}
}

func (d *pullHoldDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		return nil, err
	}
	return &pullHoldConn{Conn: conn, dialer: d}, nil
}

type pullHoldConn struct {
	net.Conn
	dialer *pullHoldDialer
}

func (c *pullHoldConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	if bytes.Contains(b, []byte("$JS.API.CONSUMER.MSG.NEXT.")) && c.dialer.pulls.Add(1) == c.dialer.nth {
		close(c.dialer.held)
		<-c.dialer.release
	}
	return n, err
}

func TestPullConsumerBatchHandledBeforePullRequestReturns(t *testing.T) {
	const msgs = 20
	for _, mode := range []string{"Consume", "Messages"} {
		t.Run(mode, func(t *testing.T) {
			withJSServerInstance(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream, inst *testservice.Instance) {
				ctx := newTesterCtx(t, 10*time.Second)
				if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}}); err != nil {
					t.Fatal(err)
				}
				for range msgs {
					if _, err := js.Publish(ctx, "FOO", []byte("msg")); err != nil {
						t.Fatal(err)
					}
				}

				// With a batch of 4, the second pull request asks for 3 more
				// messages after the third one was handled.
				d := &pullHoldDialer{nth: 2, held: make(chan struct{}), release: make(chan struct{})}
				// A write buffer this small makes every publish write to the
				// connection before it returns.
				nc := dialInstance(t, inst, nats.SetCustomDialer(d), nats.WriteBufferSize(1))
				release := sync.OnceFunc(func() { close(d.release) })
				t.Cleanup(release)
				c, err := newJetStream(t, nc).CreateOrUpdateConsumer(ctx, "foo", jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy})
				if err != nil {
					t.Fatal(err)
				}

				received := make(chan struct{}, msgs)
				switch mode {
				case "Consume":
					cc, err := c.Consume(func(jetstream.Msg) { received <- struct{}{} }, jetstream.PullMaxMessages(4))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(cc.Stop)
				case "Messages":
					it, err := c.Messages(jetstream.PullMaxMessages(4))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(it.Stop)
					go func() {
						for {
							if _, err := it.Next(); err != nil {
								return
							}
							received <- struct{}{}
						}
					}()
				}
				expect := func(n int, when string) {
					t.Helper()
					for i := range n {
						select {
						case <-received:
						case <-time.After(5 * time.Second):
							t.Fatalf("Expected %d messages %s; got %d", n, when, i)
						}
					}
				}

				select {
				case <-d.held:
				case <-time.After(5 * time.Second):
					t.Fatal("Second pull request was not sent")
				}
				expect(7, "while the pull request is being published")
				// Let the consumer finish with the last message, so that
				// only the publish returning can trigger the next pull request.
				time.Sleep(100 * time.Millisecond)
				release()
				expect(msgs-7, "after the pull request was published")
			})
		})
	}
}

func TestPullConsumerEmptyMessageWithStatusHeader(t *testing.T) {
	// A stream message may have its own "Status" header and no payload. It
	// must be delivered, not taken for a status message from the server.
	for _, test := range []struct {
		name string
		next func(*testing.T, jetstream.Consumer) (jetstream.Msg, error)
	}{
		{"fetch", func(t *testing.T, c jetstream.Consumer) (jetstream.Msg, error) {
			batch, err := c.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
			if err != nil {
				return nil, err
			}
			msg := <-batch.Messages()
			if err := batch.Error(); err != nil {
				return nil, err
			}
			return msg, nil
		}},
		{"next", func(t *testing.T, c jetstream.Consumer) (jetstream.Msg, error) {
			return c.Next(jetstream.FetchMaxWait(2 * time.Second))
		}},
		{"messages", func(t *testing.T, c jetstream.Consumer) (jetstream.Msg, error) {
			it, err := c.Messages()
			if err != nil {
				return nil, err
			}
			defer it.Stop()
			return it.Next(jetstream.NextMaxWait(2 * time.Second))
		}},
		{"consume", func(t *testing.T, c jetstream.Consumer) (jetstream.Msg, error) {
			msgs := make(chan jetstream.Msg, 1)
			errs := make(chan error, 1)
			cc, err := c.Consume(func(msg jetstream.Msg) {
				msgs <- msg
			}, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
				select {
				case errs <- err:
				default:
				}
			}))
			if err != nil {
				return nil, err
			}
			defer cc.Stop()
			select {
			case msg := <-msgs:
				return msg, nil
			case err := <-errs:
				return nil, err
			case <-time.After(2 * time.Second):
				return nil, errors.New("timeout waiting for message")
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
				ctx := newTesterCtx(t, 10*time.Second)
				stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO"}})
				if err != nil {
					t.Fatal(err)
				}
				c, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
				if err != nil {
					t.Fatal(err)
				}
				m := nats.NewMsg("FOO")
				m.Header.Set("Status", "active")
				if _, err := js.PublishMsg(ctx, m); err != nil {
					t.Fatal(err)
				}

				msg, err := test.next(t, c)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				if msg == nil {
					t.Fatal("Expected a message; got none")
				}
				if got := msg.Headers().Get("Status"); got != "active" {
					t.Fatalf("Expected Status header %q; got %q", "active", got)
				}
				if len(msg.Data()) != 0 {
					t.Fatalf("Expected no payload; got %q", msg.Data())
				}
				if err := msg.Ack(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
