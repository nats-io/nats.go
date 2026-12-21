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

func TestCollectObjectsComplete(t *testing.T) {
	updates := make(chan *ObjectInfo, 3)
	updates <- &ObjectInfo{ObjectMeta: ObjectMeta{Name: "first"}}
	updates <- &ObjectInfo{ObjectMeta: ObjectMeta{Name: "second"}}
	updates <- nil // end of initial values

	objs, err := collectObjects(context.Background(), updates)
	if err != nil {
		t.Fatalf("collectObjects() error = %v", err)
	}
	if len(objs) != 2 {
		t.Fatalf("collectObjects() returned %d objects, want 2", len(objs))
	}
	if objs[0].Name != "first" || objs[1].Name != "second" {
		t.Fatalf("collectObjects() returned %q and %q", objs[0].Name, objs[1].Name)
	}
}

// A watcher closes its channel when its subscription goes away. That is not the
// end-of-initial-values marker, and a receive from a closed channel also yields
// nil, so the listing has to report an error instead of a partial result.
func TestCollectObjectsWatcherClosed(t *testing.T) {
	updates := make(chan *ObjectInfo, 2)
	updates <- &ObjectInfo{ObjectMeta: ObjectMeta{Name: "first"}}
	close(updates)

	objs, err := collectObjects(context.Background(), updates)
	if !errors.Is(err, ErrObjectWatcherClosed) {
		t.Fatalf("collectObjects() error = %v, want %v", err, ErrObjectWatcherClosed)
	}
	if objs != nil {
		t.Fatalf("collectObjects() returned partial results: %v", objs)
	}
}

func TestCollectObjectsContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	updates := make(chan *ObjectInfo, 1)
	updates <- &ObjectInfo{ObjectMeta: ObjectMeta{Name: "first"}}
	cancel()

	objs, err := collectObjects(ctx, updates)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("collectObjects() error = %v, want %v", err, context.Canceled)
	}
	if objs != nil {
		t.Fatalf("collectObjects() returned partial results: %v", objs)
	}
}

func TestCollectObjectsDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	objs, err := collectObjects(ctx, make(chan *ObjectInfo))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("collectObjects() error = %v, want %v", err, context.DeadlineExceeded)
	}
	if objs != nil {
		t.Fatalf("collectObjects() returned partial results: %v", objs)
	}
}
