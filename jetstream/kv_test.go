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
	"context"
	"errors"
	"testing"
	"time"
)

type fakeKeyWatcher struct {
	updates chan KeyValueEntry
}

func (w *fakeKeyWatcher) Updates() <-chan KeyValueEntry { return w.updates }
func (w *fakeKeyWatcher) Stop() error                   { return nil }

func drainLister(t *testing.T, kl KeyLister) []string {
	t.Helper()
	var keys []string
	timeout := time.After(5 * time.Second)
	for {
		select {
		case key, ok := <-kl.Keys():
			if !ok {
				return keys
			}
			keys = append(keys, key)
		case <-timeout:
			t.Fatal("timed out waiting for the keys channel to close")
		}
	}
}

func TestKeyListerError(t *testing.T) {
	t.Run("complete listing has no error", func(t *testing.T) {
		watcher := &fakeKeyWatcher{updates: make(chan KeyValueEntry, 3)}
		watcher.updates <- &kve{key: "a"}
		watcher.updates <- &kve{key: "b"}
		watcher.updates <- nil // initial-values marker

		kl := newKeyLister(context.Background(), watcher)
		keys := drainLister(t, kl)
		if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
			t.Fatalf("unexpected keys: %v", keys)
		}
		if err := kl.Error(); err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("watcher closing early reports ErrKeyWatcherClosed", func(t *testing.T) {
		watcher := &fakeKeyWatcher{updates: make(chan KeyValueEntry, 1)}
		watcher.updates <- &kve{key: "a"}
		close(watcher.updates) // closed before the marker

		kl := newKeyLister(context.Background(), watcher)
		keys := drainLister(t, kl)
		if len(keys) != 1 || keys[0] != "a" {
			t.Fatalf("unexpected keys: %v", keys)
		}
		if err := kl.Error(); !errors.Is(err, ErrKeyWatcherClosed) {
			t.Fatalf("expected ErrKeyWatcherClosed, got %v", err)
		}
	})

	t.Run("context cancellation reports the context error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		watcher := &fakeKeyWatcher{updates: make(chan KeyValueEntry)}
		kl := newKeyLister(ctx, watcher)
		cancel()

		if keys := drainLister(t, kl); len(keys) != 0 {
			t.Fatalf("unexpected keys: %v", keys)
		}
		if err := kl.Error(); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("Stop does not set an error", func(t *testing.T) {
		watcher := &fakeKeyWatcher{updates: make(chan KeyValueEntry)}
		kl := newKeyLister(context.Background(), watcher)
		if err := kl.Stop(); err != nil {
			t.Fatal(err)
		}
		if keys := drainLister(t, kl); len(keys) != 0 {
			t.Fatalf("unexpected keys: %v", keys)
		}
		if err := kl.Error(); err != nil {
			t.Fatalf("expected no error after Stop, got %v", err)
		}
	})
}
