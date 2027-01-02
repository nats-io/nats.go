// Copyright 2023-2026 The NATS Authors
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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type consInfoConstraint interface {
	CachedInfo() *jetstream.ConsumerInfo
	Info(context.Context) (*jetstream.ConsumerInfo, error)
}

func TestConsumerInfo(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 5*time.Second)

		for _, consType := range []string{"pull", "push"} {
			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			t.Run(fmt.Sprintf("get %s consumer info, ok", consType), func(t *testing.T) {
				var c consInfoConstraint
				if consType == "pull" {
					c, err = s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
						Durable:     "cons",
						AckPolicy:   jetstream.AckExplicitPolicy,
						Description: "test consumer",
					})
				} else {
					c, err = s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{
						DeliverSubject: "inbox",
						Durable:        "cons",
						AckPolicy:      jetstream.AckExplicitPolicy,
						Description:    "test consumer",
					})
				}
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				info, err := c.Info(ctx)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				if info.Stream != "foo" {
					t.Fatalf("Invalid stream name; expected: 'foo'; got: %s", info.Stream)
				}
				if info.Config.Description != "test consumer" {
					t.Fatalf("Invalid consumer description; expected: 'test consumer'; got: %s", info.Config.Description)
				}
				if info.Config.PauseUntil != nil {
					t.Fatalf("Consumer should not be paused")
				}
				if info.Paused != false {
					t.Fatalf("Consumer should not be paused")
				}
				if info.PauseRemaining != 0 {
					t.Fatalf("Consumer should not be paused")
				}

				// update consumer and see if info is updated

				if consType == "pull" {
					_, err = s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
						Durable:     "cons",
						AckPolicy:   jetstream.AckExplicitPolicy,
						Description: "updated consumer",
					})
				} else {
					_, err = s.CreateOrUpdatePushConsumer(ctx, jetstream.ConsumerConfig{
						DeliverSubject: "inbox",
						Durable:        "cons",
						AckPolicy:      jetstream.AckExplicitPolicy,
						Description:    "updated consumer",
					})
				}
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				info, err = c.Info(ctx)
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				if info.Stream != "foo" {
					t.Fatalf("Invalid stream name; expected: 'foo'; got: %s", info.Stream)
				}
				if info.Config.Description != "updated consumer" {
					t.Fatalf("Invalid consumer description; expected: 'updated consumer'; got: %s", info.Config.Description)
				}
			})

			t.Run(fmt.Sprintf("%s consumer does not exist", consType), func(t *testing.T) {
				s, err := js.Stream(ctx, "foo")
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				var c consInfoConstraint
				if consType == "pull" {
					c, err = s.Consumer(ctx, "cons")
				} else {
					c, err = s.PushConsumer(ctx, "cons")
				}
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				if err := s.DeleteConsumer(ctx, "cons"); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				_, err = c.Info(ctx)
				if err == nil || !errors.Is(err, jetstream.ErrConsumerNotFound) {
					t.Fatalf("Expected error: %v; got: %v", jetstream.ErrConsumerNotFound, err)
				}
			})
			if err := js.DeleteStream(ctx, "foo"); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}
	})
}

func TestConsumerOverflow(t *testing.T) {
	t.Run("fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				PriorityPolicy: jetstream.PriorityPolicyOverflow,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Check that consumer got proper priority policy and TTL
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyOverflow {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyOverflow, info.Config.PriorityPolicy)
			}

			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			// We are below overflow, so we should not get any messages.
			msgs, err := c.Fetch(10, jetstream.FetchMinPending(110), jetstream.FetchMaxWait(500*time.Millisecond), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count := 0
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
			}
			if count != 0 {
				t.Fatalf("Expected 0 messages, got %d", count)
			}

			// Add more messages
			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			msgs, err = c.Fetch(10, jetstream.FetchMinPending(110), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count = 0
			for msg := range msgs.Messages() {
				if err := msg.DoubleAck(context.Background()); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				count++
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)
			}

			// try fetching messages with min ack pending
			msgs, err = c.Fetch(10, jetstream.FetchMaxWait(500*time.Millisecond), jetstream.FetchMinAckPending(10), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count = 0
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
			}
			if count != 0 {
				t.Fatalf("Expected 0 messages, got %d", count)
			}

			// now fetch some more messages but do not ack them,
			// we will test min ack pending
			msgs, err = c.Fetch(10, jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count = 0
			for range msgs.Messages() {
				count++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)
			}

			// now fetch messages with min ack pending
			msgs, err = c.Fetch(10, jetstream.FetchMinAckPending(10), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count = 0
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)
			}
		})
	})

	t.Run("consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				PriorityPolicy: jetstream.PriorityPolicyOverflow,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Check that consumer got proper priority policy and TTL
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyOverflow {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyOverflow, info.Config.PriorityPolicy)
			}

			for i := range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte(fmt.Sprintf("hello %d", i)))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			count := atomic.Uint32{}

			handler := func(m jetstream.Msg) {
				if err := m.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				count.Add(1)
			}
			cc, err := c.Consume(handler,
				jetstream.PullPriorityGroup("A"),
				jetstream.PullMinPending(110),
				jetstream.PullMaxMessages(20),
				jetstream.PullExpiry(time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			time.Sleep(3 * time.Second)
			// there are 100 messages on the stream, and min pending is 110
			// so we should not get any messages
			if count.Load() != 0 {
				t.Fatalf("Expected 0 messages, got %d", count.Load())
			}

			// Add more messages
			for i := 100; i < 200; i++ {
				_, err = js.Publish(ctx, "FOO.bar", []byte(fmt.Sprintf("hello %d", i)))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			time.Sleep(100 * time.Millisecond)
			// now we should get 91 messages, because `Consume` will
			// keep getting messages until it drops below min pending
			if count.Load() != 91 {
				t.Fatalf("Expected 91 messages, got %d", count.Load())
			}
			cc.Stop()

			// now test min ack pending
			count.Store(0)

			// consume with min ack pending
			cc, err = c.Consume(handler,
				jetstream.PullPriorityGroup("A"),
				jetstream.PullMinAckPending(5),
				jetstream.PullMaxMessages(20))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc.Stop()

			time.Sleep(100 * time.Millisecond)
			// no messages should be received, there are no pending acks
			if count.Load() != 0 {
				t.Fatalf("Expected 0 messages, got %d", count.Load())
			}
			// fetch some messages, do not ack them
			msgs, err := c.Fetch(10, jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			i := 0
			for range msgs.Messages() {
				i++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}
			if i != 10 {
				t.Fatalf("Expected 10 messages, got %d", i)
			}

			time.Sleep(100 * time.Millisecond)
			// we should process the rest of the stream minus the 10 unacked messages
			// 200 - 91 - 10 = 99
			if count.Load() != 99 {
				t.Fatalf("Expected 99 messages, got %d", count.Load())
			}
		})
	})

	t.Run("messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				PriorityPolicy: jetstream.PriorityPolicyOverflow,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Check that consumer got proper priority policy and TTL
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyOverflow {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyOverflow, info.Config.PriorityPolicy)
			}

			for i := range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte(fmt.Sprintf("hello %d", i)))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			count := atomic.Uint32{}
			errs := make(chan error, 10)
			done := make(chan struct{}, 1)
			handler := func(it jetstream.MessagesContext) {
				for {
					msg, err := it.Next()
					if err != nil {
						if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
							errs <- err
						}
						break
					}
					if err := msg.Ack(); err != nil {
						errs <- err
						break
					}
					count.Add(1)
				}
				done <- struct{}{}
			}

			it, err := c.Messages(jetstream.PullPriorityGroup("A"),
				jetstream.PullMinPending(110),
				jetstream.PullMaxMessages(20))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			go handler(it)

			time.Sleep(100 * time.Millisecond)
			// there are 100 messages on the stream, and min pending is 110
			// so we should not get any messages
			if count.Load() != 0 {
				t.Fatalf("Expected 0 messages, got %d", count.Load())
			}

			// Add more messages
			for i := 100; i < 200; i++ {
				_, err = js.Publish(ctx, "FOO.bar", []byte(fmt.Sprintf("hello %d", i)))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			time.Sleep(100 * time.Millisecond)
			// now we should get 91 messages, because `Consume` will
			// keep getting messages until it drops below min pending
			if count.Load() != 91 {
				t.Fatalf("Expected 91 messages, got %d", count.Load())
			}
			it.Stop()
			<-done

			// now test min ack pending
			count.Store(0)

			it, err = c.Messages(jetstream.PullPriorityGroup("A"),
				jetstream.PullMinAckPending(5),
				jetstream.PullMaxMessages(20))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			go handler(it)

			time.Sleep(100 * time.Millisecond)
			// no messages should be received, there are no pending acks
			if count.Load() != 0 {
				t.Fatalf("Expected 0 messages, got %d", count.Load())
			}
			// fetch some messages, do not ack them
			msgs, err := c.Fetch(10, jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			i := 0
			for range msgs.Messages() {
				i++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}
			if i != 10 {
				t.Fatalf("Expected 10 messages, got %d", i)
			}

			time.Sleep(100 * time.Millisecond)
			// we should process the rest of the stream minus the 10 unacked messages
			// 200 - 91 - 10 = 99
			if count.Load() != 99 {
				t.Fatalf("Expected 99 messages, got %d", count.Load())
			}
			it.Stop()
			<-done
		})
	})
}

func TestConsumerPinned(t *testing.T) {
	t.Run("messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPinned,
				PinnedTTL:      time.Second,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 1000 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			gcount := make(chan struct{}, 1000)
			count := atomic.Uint32{}

			// Initially pinned consumer instance
			initiallyPinned, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			handler := func(it jetstream.MessagesContext, counter *atomic.Uint32, doneCh chan struct{}) {
				for {
					msg, err := it.Next()
					if err != nil {
						break
					}
					if err := msg.Ack(); err != nil {
						break
					}
					counter.Add(1)
					gcount <- struct{}{}
				}
				doneCh <- struct{}{}
			}
			// test priority group validation
			// invalid priority group
			_, err = initiallyPinned.Messages(jetstream.PullPriorityGroup("BAD"))
			if err == nil || err.Error() != "nats: invalid jetstream option: invalid priority group" {
				t.Fatalf("Expected invalid priority group error, got %v", err)
			}

			// no priority group
			_, err = initiallyPinned.Messages()
			if err == nil || err.Error() != "nats: invalid jetstream option: priority group is required for priority consumer" {
				t.Fatalf("Expected invalid priority group error")
			}

			ipDoneCh := make(chan struct{})
			ip, err := initiallyPinned.Messages(jetstream.PullPriorityGroup("A"), jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer ip.Stop()

			_, err = ip.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count.Store(1)
			go handler(ip, &count, ipDoneCh)

			time.Sleep(100 * time.Millisecond)

			// Second consume instance that should remain passive.
			notPinnedC := atomic.Uint32{}
			npDoneCh := make(chan struct{})
			np, err := c.Messages(jetstream.PullPriorityGroup("A"), jetstream.PullHeartbeat(500*time.Millisecond))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer np.Stop()
			go handler(np, &notPinnedC, npDoneCh)

			waitForCounter := func(t *testing.T, c *atomic.Uint32, expected int) {
				t.Helper()

			outer:
				for {
					select {
					case <-gcount:
						if c.Load() == uint32(expected) {
							break outer
						}
					case <-time.After(10 * time.Second):
						t.Fatalf("Did not get all messages in time; expected %d, got %d", expected, c.Load())
					}
				}
			}

			waitForCounter(t, &count, 1000)
			if notPinnedC.Load() != 0 {
				t.Fatalf("Expected 0 messages for not pinned, got %d", notPinnedC.Load())
			}

			count.Store(0)
			ip.Stop()
			// Wait for ip's queued pull requests to drain server-side before
			// publishing. Otherwise the server can dispatch one of the new
			// messages to ip's stale pull (delivered to a dead inbox →
			// ack_pending until AckWait), leaving np with 99 of 100 and the
			// test hanging on the 10s timeout.
			checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
				ci, err := c.Info(ctx)
				if err != nil {
					return err
				}
				if ci.NumWaiting > 1 {
					return fmt.Errorf("waiting for ip pull drain: NumWaiting=%d", ci.NumWaiting)
				}
				return nil
			})
			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}
			time.Sleep(100 * time.Millisecond)
			if notPinnedC.Load() != 0 {
				t.Fatalf("Expected 0 messages for not pinned, got %d", notPinnedC.Load())
			}

			//wait for pinned ttl to expire and messages to be consumed by the second consumer
			waitForCounter(t, &notPinnedC, 100)
			if count.Load() != 0 {
				t.Fatalf("Expected 0 messages for pinned, got %d", count.Load())
			}
			np.Stop()
			select {
			case <-ipDoneCh:
			case <-time.After(5 * time.Second):
				t.Fatalf("Expected pinned consumer to be done")
			}
			select {
			case <-npDoneCh:
			case <-time.After(5 * time.Second):
				t.Fatalf("Expected not pinned consumer to be done")
			}
		})
	})

	t.Run("consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPinned,
				PinnedTTL:      1 * time.Second,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 1000 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			// Initially pinned consumer instance
			initiallyPinned, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// test priority group validation
			// invalid priority group
			_, err = initiallyPinned.Consume(func(m jetstream.Msg) {
			}, jetstream.PullPriorityGroup("BAD"))
			if err == nil || err.Error() != "nats: invalid jetstream option: invalid priority group" {
				t.Fatalf("Expected invalid priority group error")
			}

			// no priority group
			_, err = initiallyPinned.Consume(func(m jetstream.Msg) {})
			if err == nil || err.Error() != "nats: invalid jetstream option: priority group is required for priority consumer" {
				t.Fatalf("Expected invalid priority group error")
			}

			pinnedCount := atomic.Uint32{}
			pinnedDone := make(chan struct{})
			ip, err := initiallyPinned.Consume(func(m jetstream.Msg) {
				if err := m.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				if pinnedCount.Add(1) == 1000 {
					close(pinnedDone)
				}
			}, jetstream.PullThresholdMessages(10), jetstream.PullPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer ip.Stop()

			time.Sleep(100 * time.Millisecond)

			// Second consume instance that should remain passive.
			notPinnedCount := atomic.Uint32{}
			notPinnedDone := make(chan struct{})
			np, err := c.Consume(func(m jetstream.Msg) {
				if err := m.Ack(); err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				if notPinnedCount.Add(1) == 100 {
					close(notPinnedDone)
				}

			}, jetstream.PullPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer np.Stop()

			select {
			case <-pinnedDone:
			case <-time.After(10 * time.Second):
				t.Fatalf("Expected pinned consumer to be done")
			}
			if notPinnedCount.Load() != 0 {
				t.Fatalf("Expected 0 messages for not pinned, got %d", notPinnedCount.Load())
			}

			pinnedCount.Store(0)
			ip.Stop()
			// Wait for ip's queued pull requests to drain server-side before
			// publishing. Otherwise the server can dispatch one of the new
			// messages to ip's stale pull (delivered to a dead inbox →
			// ack_pending until AckWait), leaving np with 99 of 100 and the
			// test hanging on the 10s timeout.
			checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
				ci, err := c.Info(ctx)
				if err != nil {
					return err
				}
				if ci.NumWaiting > 1 {
					return fmt.Errorf("waiting for ip pull drain: NumWaiting=%d", ci.NumWaiting)
				}
				return nil
			})
			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}
			time.Sleep(100 * time.Millisecond)
			if notPinnedCount.Load() != 0 {
				t.Fatalf("Expected 0 messages for not pinned, got %d", notPinnedCount.Load())
			}

			//wait for pinned ttl to expire and messages to be consumed by the second consumer
			select {
			case <-notPinnedDone:
			case <-time.After(10 * time.Second):
				t.Fatalf("Expected not pinned consumer to be done after pinned ttl expired")
			}
			if pinnedCount.Load() != 0 {
				t.Fatalf("Expected 0 messages for pinned, got %d", pinnedCount.Load())
			}
		})
	})

	t.Run("fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPinned,
				PinnedTTL:      time.Second,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// Check that consumer got proper priority policy and TTL
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyPinned {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyPinned, info.Config.PriorityPolicy)
			}
			if info.Config.PinnedTTL != time.Second {
				t.Fatalf("Invalid pinned TTL; expected: %v; got: %v", time.Second, info.Config.PinnedTTL)
			}

			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			// Initial fetch.
			// Should get all messages and get a Pin ID.
			msgs, err := c.Fetch(10, jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count := 0
			id := ""
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
				natsMsgId := msg.Headers().Get("Nats-Pin-Id")
				if id == "" {
					id = natsMsgId
				} else {
					if id != natsMsgId {
						t.Fatalf("Expected Nats-Msg-Id to be the same for all messages")
					}
				}
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)

			}

			// Different consumer instance.
			cdiff, err := js.Consumer(ctx, "foo", "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msgs, err = cdiff.Fetch(10, jetstream.FetchMaxWait(200*time.Millisecond), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			count = 0
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
			}
			if count != 0 {
				t.Fatalf("Expected 0 messages, got %d", count)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}

			count = 0

			// Now lets fetch from the pinned one, which should be fine.
			msgs, err = c.Fetch(10, jetstream.FetchMaxWait(3*time.Second), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for msg := range msgs.Messages() {
				if pinId := msg.Headers().Get("Nats-Pin-Id"); pinId == "" {
					t.Fatalf("missing Nats-Pin-Id header")
				}
				msg.Ack()
				count++
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}

			// Wait for the TTL to expire, expect different ID
			count = 0
			time.Sleep(1500 * time.Millisecond)
			// The same instance, should work fine.

			msgs, err = c.Fetch(10, jetstream.FetchMaxWait(500*time.Millisecond), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for msg := range msgs.Messages() {
				msg.Ack()
				count++
			}
			if !errors.Is(msgs.Error(), jetstream.ErrPinIDMismatch) {
				t.Fatalf("Expected error: %v, got: %v", jetstream.ErrPinIDMismatch, msgs.Error())
			}
			if count != 0 {
				t.Fatalf("Expected 0 messages, got %d", count)
			}

			msgs, err = c.Fetch(10, jetstream.FetchMaxWait(500*time.Millisecond), jetstream.FetchPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for msg := range msgs.Messages() {
				if msg == nil {
					break
				}
				newId := msg.Headers().Get("Nats-Pin-Id")
				if newId == id {
					t.Fatalf("Expected new pull to have different ID. old: %s, new: %s", id, newId)
				}
				msg.Ack()
				count++
			}
			if msgs.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs.Error())
			}
			if count != 10 {
				t.Fatalf("Expected 10 messages, got %d", count)
			}
		})
	})
}

func TestConsumerUnpin(t *testing.T) {
	t.Run("unpin consumer", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPinned,
				PinnedTTL:      50 * time.Second,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for range 1000 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			msgs, err := c.Messages(jetstream.PullPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs.Stop()

			msg, err := msgs.Next()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			firstPinID := msg.Headers().Get("Nats-Pin-Id")
			if firstPinID == "" {
				t.Fatalf("Expected pinned message")
			}

			second, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			noMsgs, err := second.Messages(jetstream.PullPriorityGroup("A"))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer noMsgs.Stop()

			done := make(chan struct{})
			errC := make(chan error)
			go func() {
				_, err := noMsgs.Next()
				if err != nil {
					errC <- err
					return
				}
				done <- struct{}{}
			}()

			select {
			case <-done:
				t.Fatalf("Expected no message")
			case <-time.After(500 * time.Millisecond):
				noMsgs.Stop()
			}
			select {
			case <-time.After(5 * time.Second):
				t.Fatalf("Expected error")
			case err := <-errC:
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					t.Fatalf("Expected error: %v, got: %v", jetstream.ErrMsgIteratorClosed, err)
				}
			}

			third, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			yesMsgs, err := third.Messages(jetstream.PullPriorityGroup("A"), jetstream.PullExpiry(time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer yesMsgs.Stop()

			go func() {
				msg, err := yesMsgs.Next()
				newPinID := msg.Headers().Get("Nats-Pin-Id")
				if newPinID == firstPinID || newPinID == "" {
					errC <- fmt.Errorf("Expected new pin ID, got %s", newPinID)
					return
				}
				if err != nil {
					errC <- err
					return
				}
				done <- struct{}{}
			}()

			err = s.UnpinConsumer(ctx, "cons", "A")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			select {
			case <-done:
			case err := <-errC:
				t.Fatalf("Unexpected error: %v", err)
			case <-time.After(4 * time.Second):
				t.Fatalf("Should not time out")
			}
		})
	})
	t.Run("consumer not found", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// try unpinning consumer with invalid name
			err = s.UnpinConsumer(ctx, "cons", "A")
			if !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("Expected error: %v, got: %v", jetstream.ErrConsumerNotFound, err)
			}
		})
	})
}

func TestConsumerPrioritized(t *testing.T) {
	t.Run("consume", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPrioritized,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// Check that consumer got proper priority policy
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyPrioritized {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyPrioritized, info.Config.PriorityPolicy)
			}
			cons1, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cons2, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := sync.WaitGroup{}
			wg.Add(100)
			errs := make(chan error, 100)
			// The first pull request covers all messages: while the higher priority
			// has none active, the lower one gets messages.
			cc1, err := cons1.Consume(func(m jetstream.Msg) {
				if err := m.Ack(); err != nil {
					errs <- fmt.Errorf("Failed to ack message: %v", err)
				}
				wg.Done()
			}, jetstream.PullPriorityGroup("A"), jetstream.PullPrioritized(0), jetstream.PullMaxMessages(100))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc1.Stop()

			cc2, err := cons2.Consume(func(m jetstream.Msg) {
				errs <- fmt.Errorf("Should not receive message")
				if err := m.Ack(); err != nil {
					errs <- fmt.Errorf("Failed to ack message: %v", err)
				}
				wg.Done()
			}, jetstream.PullPriorityGroup("A"), jetstream.PullPrioritized(1), jetstream.PullMaxMessages(10))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer cc2.Stop()

			for i := 0; i < 100; i++ {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			wg.Wait()
			select {
			case err := <-errs:
				t.Fatalf("Unexpected error: %v", err)
			default:
			}
		})
	})

	t.Run("fetch", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				Description:    "test consumer",
				PriorityPolicy: jetstream.PriorityPolicyPrioritized,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// Check that consumer got proper priority policy
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyPrioritized {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyPrioritized, info.Config.PriorityPolicy)
			}
			cons1, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cons2, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// lower priority
			msgs1, err := cons1.Fetch(100, jetstream.FetchPriorityGroup("A"), jetstream.FetchPrioritized(1), jetstream.FetchMaxWait(time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			// higher priority
			msgs2, err := cons2.Fetch(75, jetstream.FetchPriorityGroup("A"), jetstream.FetchPrioritized(0), jetstream.FetchMaxWait(time.Second))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			for i := 0; i < 100; i++ {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			count1 := 0
			for range msgs1.Messages() {
				count1++
			}
			if msgs1.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs1.Error())
			}
			if count1 != 25 {
				t.Fatalf("Expected 25 messages, got %d", count1)
			}

			count2 := 0
			for range msgs2.Messages() {
				count2++
			}
			if msgs2.Error() != nil {
				t.Fatalf("Unexpected error: %v", msgs2.Error())
			}
			if count2 != 75 {
				t.Fatalf("Expected 75 messages, got %d", count2)
			}
		})
	})

	t.Run("messages", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
			ctx := newTesterCtx(t, 5*time.Second)

			s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
				Durable:        "cons",
				AckPolicy:      jetstream.AckExplicitPolicy,
				PriorityPolicy: jetstream.PriorityPolicyPrioritized,
				PriorityGroups: []string{"A"},
			})
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			// Check that consumer got proper priority policy
			info := c.CachedInfo()
			if info.Config.PriorityPolicy != jetstream.PriorityPolicyPrioritized {
				t.Fatalf("Invalid priority policy; expected: %v; got: %v", jetstream.PriorityPolicyPrioritized, info.Config.PriorityPolicy)
			}
			cons1, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			cons2, err := s.Consumer(ctx, "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			wg := sync.WaitGroup{}
			wg.Add(100)
			errs := make(chan error, 100)
			// The first pull request covers all messages: while the higher priority
			// has none active, the lower one gets messages.
			msgs1, err := cons1.Messages(jetstream.PullPriorityGroup("A"), jetstream.PullPrioritized(0), jetstream.PullMaxMessages(100))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs1.Stop()
			go func() {
				for {
					msg, err := msgs1.Next()
					if err != nil {
						return
					}
					if err := msg.Ack(); err != nil {
						return
					}
					wg.Done()
				}
			}()

			time.Sleep(100 * time.Millisecond)

			msgs2, err := cons2.Messages(jetstream.PullPriorityGroup("A"), jetstream.PullPrioritized(1), jetstream.PullMaxMessages(10))
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			defer msgs2.Stop()
			go func() {
				for {
					msg, err := msgs2.Next()
					if err != nil {
						return
					}
					errs <- fmt.Errorf("Should not receive message")
					if err := msg.Ack(); err != nil {
						return
					}
					wg.Done()
				}
			}()
			for range 100 {
				_, err = js.Publish(ctx, "FOO.bar", []byte("hello"))
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
			}

			wg.Wait()
			select {
			case err := <-errs:
				t.Fatalf("Unexpected error: %v", err)
			default:
			}
		})
	})

}

func TestConsumerCachedInfo(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 5*time.Second)

		for _, consType := range []string{"pull", "push"} {
			t.Run(consType, func(t *testing.T) {
				s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}
				var c consInfoConstraint
				if consType == "pull" {
					c, err = s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
						Durable:     "cons",
						AckPolicy:   jetstream.AckExplicitPolicy,
						Description: "test consumer",
					})
				} else {
					c, err = s.CreateOrUpdatePushConsumer(ctx, jetstream.ConsumerConfig{
						DeliverSubject: "inbox",
						Durable:        "cons",
						AckPolicy:      jetstream.AckExplicitPolicy,
						Description:    "test consumer",
					})
				}
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				info := c.CachedInfo()

				if info.Stream != "foo" {
					t.Fatalf("Invalid stream name; expected: 'foo'; got: %s", info.Stream)
				}
				if info.Config.Description != "test consumer" {
					t.Fatalf("Invalid consumer description; expected: 'test consumer'; got: %s", info.Config.Description)
				}

				// update consumer and see if info is updated
				if consType == "pull" {
					_, err = s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
						Durable:     "cons",
						AckPolicy:   jetstream.AckExplicitPolicy,
						Description: "updated consumer",
					})
				} else {
					_, err = s.CreateOrUpdatePushConsumer(ctx, jetstream.ConsumerConfig{
						DeliverSubject: "inbox",
						Durable:        "cons",
						AckPolicy:      jetstream.AckExplicitPolicy,
						Description:    "updated consumer",
					})
				}
				if err != nil {
					t.Fatalf("Unexpected error: %v", err)
				}

				info = c.CachedInfo()

				if info.Stream != "foo" {
					t.Fatalf("Invalid stream name; expected: 'foo'; got: %s", info.Stream)
				}

				// description should not be updated when using cached values
				if info.Config.Description != "test consumer" {
					t.Fatalf("Invalid consumer description; expected: 'updated consumer'; got: %s", info.Config.Description)
				}
			})
			if err := js.DeleteStream(ctx, "foo"); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}
	})
}

func TestJetStreamPauseAndResumeConsumer(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := context.Background()

		_, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "TEST",
			Subjects: []string{"foo"},
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		_, err = js.CreateConsumer(ctx, "TEST", jetstream.ConsumerConfig{
			Durable:   "cons",
			AckPolicy: jetstream.AckExplicitPolicy,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		t.Run("pause consumer", func(t *testing.T) {
			pauseUntil := time.Now().Add(1 * time.Minute)
			resp, err := js.PauseConsumer(ctx, "TEST", "cons", pauseUntil)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if !resp.Paused {
				t.Fatal("Consumer should be paused")
			}
			if resp.PauseRemaining <= 0 {
				t.Fatal("PauseRemaining should be greater than 0")
			}
		})

		t.Run("resume consumer", func(t *testing.T) {
			resp, err := js.ResumeConsumer(ctx, "TEST", "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}

			if resp.Paused {
				t.Fatal("Consumer should not be paused")
			}
			if resp.PauseRemaining != 0 {
				t.Fatal("PauseRemaining should be 0")
			}
		})

		t.Run("pause consumer with invalid stream name", func(t *testing.T) {
			_, err := js.PauseConsumer(ctx, "", "cons", time.Now())
			if err == nil {
				t.Fatal("Expected error for empty stream name")
			}
		})

		t.Run("resume consumer with invalid stream name", func(t *testing.T) {
			_, err := js.ResumeConsumer(ctx, "", "cons")
			if err == nil {
				t.Fatal("Expected error for empty stream name")
			}
		})
	})
}

func TestJetStreamResetConsumer(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := context.Background()

		_, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "TEST",
			Subjects: []string{"foo"},
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		for i := range 10 {
			if _, err := js.Publish(ctx, "foo", fmt.Appendf(nil, "msg-%d", i)); err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
		}

		cons, err := js.CreateConsumer(ctx, "TEST", jetstream.ConsumerConfig{
			Durable:   "cons",
			AckPolicy: jetstream.AckExplicitPolicy,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		t.Run("reset to ack floor", func(t *testing.T) {
			// Drain 5 messages without ack so ack_floor stays 0 and the
			// next fetch after reset is observably different from no-op.
			batch, err := cons.Fetch(5)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			for range batch.Messages() {
			}

			resp, err := js.ResetConsumer(ctx, "TEST", "cons")
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if resp.ResetSeq != 1 {
				t.Fatalf("Expected ResetSeq=1, got %d", resp.ResetSeq)
			}

			next, err := cons.Fetch(1)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msg := <-next.Messages()
			if msg == nil {
				t.Fatalf("Expected message after reset")
			}
			meta, err := msg.Metadata()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if meta.Sequence.Stream != 1 {
				t.Fatalf("Expected stream seq 1 after reset, got %d", meta.Sequence.Stream)
			}
		})

		t.Run("reset to specific sequence", func(t *testing.T) {
			resp, err := js.ResetConsumerToSequence(ctx, "TEST", "cons", 7)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if resp.ResetSeq != 7 {
				t.Fatalf("Expected ResetSeq=7, got %d", resp.ResetSeq)
			}
			if resp.NumPending != 4 {
				t.Fatalf("Expected NumPending=4, got %d", resp.NumPending)
			}

			next, err := cons.Fetch(1)
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			msg := <-next.Messages()
			if msg == nil {
				t.Fatalf("Expected message after reset")
			}
			meta, err := msg.Metadata()
			if err != nil {
				t.Fatalf("Unexpected error: %v", err)
			}
			if meta.Sequence.Stream != 7 {
				t.Fatalf("Expected stream seq 7 after reset, got %d", meta.Sequence.Stream)
			}
		})

		t.Run("reset with empty stream name", func(t *testing.T) {
			_, err := js.ResetConsumer(ctx, "", "cons")
			if err == nil {
				t.Fatalf("Expected error for empty stream name")
			}
		})

		t.Run("reset to seq with empty stream name", func(t *testing.T) {
			_, err := js.ResetConsumerToSequence(ctx, "", "cons", 1)
			if err == nil {
				t.Fatalf("Expected error for empty stream name")
			}
		})
	})
}

func TestConsumerInfoCacheConcurrent(t *testing.T) {
	withJSServer(t, func(t *testing.T, _ *nats.Conn, js jetstream.JetStream) {
		ctx := newTesterCtx(t, 30*time.Second)

		s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "foo", Subjects: []string{"FOO.*"}})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:   "d",
			AckPolicy: jetstream.AckExplicitPolicy,
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}

		for i := 0; i < 20; i++ {
			if _, err := js.Publish(ctx, "FOO.x", []byte(fmt.Sprintf("msg-%d", i))); err != nil {
				t.Fatalf("Unexpected error during publish: %v", err)
			}
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 64)
		report := func(err error) {
			if err == nil {
				return
			}
			select {
			case errCh <- err:
			default:
			}
		}

		for i := 0; i < 4; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for j := 0; j < 40; j++ {
					_, err := c.Info(ctx)
					report(err)
				}
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					_ = c.CachedInfo()
				}
			}()
		}

		for i := 0; i < 2; i++ {
			wg.Add(3)
			go func() {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					_, err := s.Info(ctx)
					report(err)
				}
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					_ = s.CachedInfo()
				}
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < 40; j++ {
					_, err := s.GetMsg(ctx, 1)
					report(err)
				}
			}()
		}

		cc, err := c.Consume(func(msg jetstream.Msg) {
			_ = msg.Ack()
		})
		if err != nil {
			t.Fatalf("Unexpected error: %v", err)
		}
		defer cc.Stop()

		wg.Wait()

		select {
		case err := <-errCh:
			t.Fatalf("concurrent op error: %v", err)
		default:
		}
	})
}
