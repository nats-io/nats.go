// Copyright 2022-2025 The NATS Authors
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
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestObjectBasics(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		_, err = js.CreateObjectStore(nil)
		expectErr(t, err, nats.ErrObjectConfigRequired)

		_, err = js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "notok!", Description: "testing"})
		expectErr(t, err, nats.ErrInvalidStoreName)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS", Description: "testing"})
		expectOk(t, err)

		// Create ~16MB object.
		blob := make([]byte, 16*1024*1024+22)
		rand.Read(blob)

		now := time.Now().UTC().Round(time.Second)
		_, err = obs.PutBytes("BLOB", blob)
		expectOk(t, err)

		// Test info
		info, err := obs.GetInfo("BLOB")
		expectOk(t, err)
		if len(info.NUID) == 0 {
			t.Fatalf("Expected object to have a NUID")
		}
		if info.ModTime.IsZero() {
			t.Fatalf("Expected object to have a non-zero ModTime")
		}
		if mt := info.ModTime.Round(time.Second); mt.Sub(now) != 0 && mt.Sub(now) != time.Second {
			t.Fatalf("Expected ModTime to be about %v, got %v", now, mt)
		}

		// Make sure the stream is sealed.
		err = obs.Seal()
		expectOk(t, err)
		si, err := js.StreamInfo("OBJ_OBJS")
		expectOk(t, err)
		if !si.Config.Sealed {
			t.Fatalf("Expected the object stream to be sealed, got %+v", si)
		}

		status, err := obs.Status()
		expectOk(t, err)
		if !status.Sealed() {
			t.Fatalf("expected sealed status")
		}
		if status.Size() == 0 {
			t.Fatalf("size is 0")
		}
		if status.Storage() != nats.FileStorage {
			t.Fatalf("status reports %d storage", status.Storage())
		}
		if status.Description() != "testing" {
			t.Fatalf("invalid description: '%s'", status.Description())
		}

		// Now get the object back.
		result, err := obs.Get("BLOB")
		expectOk(t, err)
		expectOk(t, result.Error())
		defer result.Close()

		// Now get the object back with a context option.
		result, err = obs.Get("BLOB", nats.Context(context.Background()))
		expectOk(t, err)
		expectOk(t, result.Error())
		defer result.Close()

		// Check info.
		info, err = result.Info()
		expectOk(t, err)
		if info.Size != uint64(len(blob)) {
			t.Fatalf("Size does not match, %d vs %d", info.Size, len(blob))
		}

		// Check result.
		copy, err := io.ReadAll(result)
		expectOk(t, err)
		if !bytes.Equal(copy, blob) {
			t.Fatalf("Result not the same")
		}

		// Check simple errors.
		_, err = obs.Get("FOO")
		expectErr(t, err, nats.ErrObjectNotFound)

		_, err = obs.Get("")
		expectErr(t, err, nats.ErrNameRequired)

		_, err = obs.PutBytes("", blob)
		expectErr(t, err, nats.ErrBadObjectMeta)

		// Test delete.
		err = js.DeleteObjectStore("OBJS")
		expectOk(t, err)
		_, err = obs.Get("BLOB")
		expectErr(t, err, nats.ErrStreamNotFound)
	})
}

func TestGetObjectDigestMismatch(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "FOO"})
		expectOk(t, err)

		_, err = obs.PutString("A", "abc")
		expectOk(t, err)
		res, err := obs.Get("A")
		expectOk(t, err)
		// first read should be successful
		data, err := io.ReadAll(res)
		expectOk(t, err)
		if string(data) != "abc" {
			t.Fatalf("Expected result: 'abc'; got: %s", string(data))
		}

		info, err := obs.GetInfo("A")
		expectOk(t, err)

		// add new chunk after using Put(), this will change the digest hash on Get()
		_, err = js.Publish(fmt.Sprintf("$O.FOO.C.%s", info.NUID), []byte("123"))
		expectOk(t, err)

		res, err = obs.Get("A")
		expectOk(t, err)
		_, err = io.ReadAll(res)
		expectErr(t, err, nats.ErrDigestMismatch)
		expectErr(t, res.Error(), nats.ErrDigestMismatch)
	})
}

func TestDefaultObjectStatus(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS", Description: "testing"})
		expectOk(t, err)

		blob := make([]byte, 1024*1024+22)
		rand.Read(blob)

		_, err = obs.PutBytes("BLOB", blob)
		expectOk(t, err)

		status, err := obs.Status()
		expectOk(t, err)
		if status.BackingStore() != "JetStream" {
			t.Fatalf("invalid backing store kind: %s", status.BackingStore())
		}
		bs := status.(*nats.ObjectBucketStatus)
		info := bs.StreamInfo()
		if info.Config.Name != "OBJ_OBJS" {
			t.Fatalf("invalid stream name %+v", info)
		}
	})
}

func TestObjectGetFileReplacesExistingContents(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream()
		expectOk(t, err)
		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "FILES"})
		expectOk(t, err)
		for _, data := range [][]byte{[]byte("new"), {}} {
			t.Run(fmt.Sprintf("size=%d", len(data)), func(t *testing.T) {
				_, err := obs.PutBytes("object", data)
				expectOk(t, err)
				file := filepath.Join(t.TempDir(), "object")
				err = os.WriteFile(file, []byte("previous contents"), 0600)
				expectOk(t, err)

				err = obs.GetFile("object", file)
				expectOk(t, err)
				restored, err := os.ReadFile(file)
				expectOk(t, err)
				if !bytes.Equal(restored, data) {
					t.Fatalf("Expected %q, got %q", data, restored)
				}
			})
		}
	})
}

func TestObjectFileBasics(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "FILES"})
		expectOk(t, err)

		// Create ~8MB object.
		blob := make([]byte, 8*1024*1024+33)
		rand.Read(blob)

		tmpFile, err := os.CreateTemp("", "objfile")
		expectOk(t, err)
		defer os.Remove(tmpFile.Name()) // clean up
		err = os.WriteFile(tmpFile.Name(), blob, 0600)
		expectOk(t, err)

		_, err = obs.PutFile(tmpFile.Name())
		expectOk(t, err)

		tmpResult, err := os.CreateTemp("", "objfileresult")
		expectOk(t, err)
		defer os.Remove(tmpResult.Name()) // clean up

		err = obs.GetFile(tmpFile.Name(), tmpResult.Name())
		expectOk(t, err)

		// Make sure they are the same.
		original, err := os.ReadFile(tmpFile.Name())
		expectOk(t, err)

		restored, err := os.ReadFile(tmpResult.Name())
		expectOk(t, err)

		if !bytes.Equal(original, restored) {
			t.Fatalf("Files did not match")
		}
	})
}

func TestObjectMulti(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "TEST_FILES"})
		expectOk(t, err)

		numFiles := 0
		fis, _ := os.ReadDir(".")
		for _, fi := range fis {
			fn := fi.Name()
			// Just grab clean test files.
			if filepath.Ext(fn) != ".go" || fn[0] == '.' || fn[0] == '#' {
				continue
			}
			_, err = obs.PutFile(fn)
			expectOk(t, err)
			numFiles++
		}
		expectOk(t, obs.Seal())

		_, err = js.StreamInfo("OBJ_TEST_FILES")
		expectOk(t, err)

		result, err := obs.Get("object_test.go")
		expectOk(t, err)
		expectOk(t, result.Error())
		defer result.Close()

		_, err = result.Info()
		expectOk(t, err)

		copy, err := io.ReadAll(result)
		expectOk(t, err)

		orig, err := os.ReadFile(path.Join(".", "object_test.go"))
		expectOk(t, err)

		if !bytes.Equal(orig, copy) {
			t.Fatalf("Files did not match")
		}
	})
}

func TestObjectDeleteMarkers(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		msg := bytes.Repeat([]byte("A"), 100)
		_, err = obs.PutBytes("A", msg)
		expectOk(t, err)

		err = obs.Delete("A")
		expectOk(t, err)

		si, err := js.StreamInfo("OBJ_OBJS")
		expectOk(t, err)

		// We should have one message left, the "delete" marker.
		if si.State.Msgs != 1 {
			t.Fatalf("Expected 1 marker msg, got %d msgs", si.State.Msgs)
		}
		// For deleted object return error
		_, err = obs.GetInfo("A")
		expectErr(t, err, nats.ErrObjectNotFound)
		_, err = obs.Get("A")
		expectErr(t, err, nats.ErrObjectNotFound)

		info, err := obs.GetInfo("A", nats.GetObjectInfoShowDeleted())
		expectOk(t, err)
		// Make sure we have a delete marker, this will be there to drive Watch functionality.
		if !info.Deleted {
			t.Fatalf("Expected info to be marked as deleted")
		}
		_, err = obs.Get("A", nats.GetObjectShowDeleted())
		expectOk(t, err)
	})
}

func TestObjectMultiWithDelete(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "2OD"})
		expectOk(t, err)

		pa := bytes.Repeat([]byte("A"), 2_000_000)
		pb := bytes.Repeat([]byte("B"), 3_000_000)

		_, err = obs.PutBytes("A", pa)
		expectOk(t, err)

		// Hold onto this so we can make sure DeleteObject clears all messages, chunks and meta.
		si, err := js.StreamInfo("OBJ_2OD")
		expectOk(t, err)

		_, err = obs.PutBytes("B", pb)
		expectOk(t, err)

		pb2, err := obs.GetBytes("B")
		expectOk(t, err)

		if !bytes.Equal(pb, pb2) {
			t.Fatalf("Did not retrieve same object")
		}

		// Now delete B
		err = obs.Delete("B")
		expectOk(t, err)

		siad, err := js.StreamInfo("OBJ_2OD")
		expectOk(t, err)
		if siad.State.Msgs != si.State.Msgs+1 { // +1 more delete marker.
			t.Fatalf("Expected to have %d msgs after delete, got %d", siad.State.Msgs, si.State.Msgs+1)
		}
	})
}

func TestObjectNames(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		// Test filename like naming.
		_, err = obs.PutString("BLOB.txt", "A")
		expectOk(t, err)

		// Spaces ok
		_, err = obs.PutString("foo bar", "A")
		expectOk(t, err)

		// things that can be in a filename across multiple OSes
		// dot, asterisk, lt, gt, colon, double-quote, fwd-slash, backslash, pipe, question-mark, ampersand
		_, err = obs.PutString(".*<>:\"/\\|?&", "A")
		expectOk(t, err)

		// Errors
		_, err = obs.PutString("", "A")
		expectErr(t, err, nats.ErrBadObjectMeta)
	})
}

func TestObjectMetadata(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		bucketMetadata := map[string]string{"foo": "bar", "baz": "boo"}
		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{
			Bucket:   "META-TEST",
			Metadata: bucketMetadata,
		})
		expectOk(t, err)
		status, err := obs.Status()
		expectOk(t, err)
		for k, v := range bucketMetadata {
			if status.Metadata()[k] != v {
				t.Fatalf("invalid bucket metadata: %+v", status.Metadata())
			}
		}

		// Simple with no Meta.
		_, err = obs.PutString("A", "AAA")
		expectOk(t, err)
		buf := bytes.NewBufferString("CCC")
		objectMetadata := map[string]string{"name": "C", "description": "descC"}
		info, err := obs.Put(&nats.ObjectMeta{Name: "C", Metadata: objectMetadata}, buf)
		expectOk(t, err)
		if !reflect.DeepEqual(info.Metadata, objectMetadata) {
			t.Fatalf("invalid object metadata: %+v", info.Metadata)
		}

		meta := &nats.ObjectMeta{Name: "A"}
		meta.Description = "descA"
		meta.Headers = make(nats.Header)
		meta.Headers.Set("color", "blue")
		objectMetadata["description"] = "updated desc"
		objectMetadata["version"] = "0.1"
		meta.Metadata = objectMetadata

		// simple update that does not change the name, just adds data
		err = obs.UpdateMeta("A", meta)
		expectOk(t, err)

		info, err = obs.GetInfo("A")
		expectOk(t, err)
		if info.Name != "A" || info.Description != "descA" || info.Headers == nil || info.Headers.Get("color") != "blue" ||
			!reflect.DeepEqual(info.Metadata, objectMetadata) {
			t.Fatalf("Update failed: %+v", info)
		}

		// update that changes the name and some data
		meta = &nats.ObjectMeta{Name: "B"}
		meta.Description = "descB"
		meta.Headers = make(nats.Header)
		meta.Headers.Set("color", "red")
		meta.Metadata = nil

		err = obs.UpdateMeta("A", meta)
		expectOk(t, err)

		_, err = obs.GetInfo("A")
		if err == nil {
			t.Fatal("Object meta for original name was not removed.")
		}

		info, err = obs.GetInfo("B")
		expectOk(t, err)
		if info.Name != "B" || info.Description != "descB" || info.Headers == nil || info.Headers.Get("color") != "red" || info.Metadata != nil {
			t.Fatalf("Update failed: %+v", info)
		}

		// Change meta name to existing object's name
		meta = &nats.ObjectMeta{Name: "C"}

		err = obs.UpdateMeta("B", meta)
		expectErr(t, err, nats.ErrObjectAlreadyExists)

		err = obs.Delete("C")
		expectOk(t, err)
		err = obs.UpdateMeta("B", meta)
		expectOk(t, err)

		// delete the object to test updating against a deleted object
		err = obs.Delete("C")
		expectOk(t, err)
		err = obs.UpdateMeta("C", meta)
		expectErr(t, err, nats.ErrUpdateMetaDeleted)

		err = obs.UpdateMeta("X", meta)
		if err == nil {
			t.Fatal("Expected an error when trying to update an object that does not exist.")
		}

		// can't have a link when putting an object
		meta.Opts = &nats.ObjectMetaOptions{Link: &nats.ObjectLink{Bucket: "DoesntMatter"}}
		_, err = obs.Put(meta, nil)
		expectErr(t, err, nats.ErrLinkNotAllowed)
	})
}

func TestObjectWatch(t *testing.T) {
	expectUpdateF := func(t *testing.T, watcher nats.ObjectWatcher) func(name string) {
		return func(name string) {
			t.Helper()
			select {
			case info := <-watcher.Updates():
				if false && info.Name != name { // TODO what is supposed to happen here?
					t.Fatalf("Expected update for %q, but got %+v", name, info)
				}
			case <-time.After(time.Second):
				t.Fatalf("Did not receive an update like expected")
			}
		}
	}

	expectNoMoreUpdatesF := func(t *testing.T, watcher nats.ObjectWatcher) func() {
		return func() {
			t.Helper()
			select {
			case info := <-watcher.Updates():
				t.Fatalf("Got an unexpected update: %+v", info)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	expectInitDoneF := func(t *testing.T, watcher nats.ObjectWatcher) func() {
		return func() {
			t.Helper()
			select {
			case info := <-watcher.Updates():
				if info != nil {
					t.Fatalf("Did not get expected: %+v", info)
				}
			case <-time.After(time.Second):
				t.Fatalf("Did not receive a init done like expected")
			}
		}
	}

	t.Run("default watcher", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn) {
			js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
			expectOk(t, err)

			obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "WATCH-TEST"})
			expectOk(t, err)

			watcher, err := obs.Watch()
			expectOk(t, err)
			defer watcher.Stop()

			expectUpdate := expectUpdateF(t, watcher)
			expectNoMoreUpdates := expectNoMoreUpdatesF(t, watcher)
			expectInitDone := expectInitDoneF(t, watcher)

			// We should get a marker that is nil when all initial values are delivered.
			expectInitDone()

			_, err = obs.PutString("A", "AAA")
			expectOk(t, err)
			_, err = obs.PutString("B", "BBB")
			expectOk(t, err)

			// Initial Values.
			expectUpdate("A")
			expectUpdate("B")
			expectNoMoreUpdates()

			// Delete
			err = obs.Delete("A")
			expectOk(t, err)

			expectUpdate("A")
			expectNoMoreUpdates()

			// New
			_, err = obs.PutString("C", "CCC")
			expectOk(t, err)

			// Update Meta
			deletedInfo, err := obs.GetInfo("A", nats.GetObjectInfoShowDeleted())
			expectOk(t, err)
			if !deletedInfo.Deleted {
				t.Fatalf("Expected object to be deleted.")
			}
			meta := &deletedInfo.ObjectMeta
			meta.Description = "Making a change."
			err = obs.UpdateMeta("A", meta)
			expectErr(t, err, nats.ErrUpdateMetaDeleted)
		})
	})

	t.Run("watcher with update", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn) {
			js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
			expectOk(t, err)

			obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "WATCH-TEST"})
			expectOk(t, err)

			_, err = obs.PutString("A", "AAA")
			expectOk(t, err)
			_, err = obs.PutString("B", "BBB")
			expectOk(t, err)

			watcher, err := obs.Watch(nats.UpdatesOnly())
			expectOk(t, err)
			defer watcher.Stop()

			expectUpdate := expectUpdateF(t, watcher)
			expectNoMoreUpdates := expectNoMoreUpdatesF(t, watcher)

			// when listening for updates only, we should not receive anything when watcher is started
			expectNoMoreUpdates()

			// Delete
			err = obs.Delete("A")
			expectOk(t, err)

			expectUpdate("A")
			expectNoMoreUpdates()

			// New
			_, err = obs.PutString("C", "CCC")
			expectOk(t, err)
			expectUpdate("C")
		})
	})

	t.Run("stop watcher should not block", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, nc *nats.Conn) {
			js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
			expectOk(t, err)

			obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "WATCH-TEST"})
			expectOk(t, err)

			watcher, err := obs.Watch()
			expectOk(t, err)

			expectInitDone := expectInitDoneF(t, watcher)
			expectInitDone()

			err = watcher.Stop()
			expectOk(t, err)

			select {
			case _, ok := <-watcher.Updates():
				if ok {
					t.Fatal("Expected channel to be closed")
				}
			case <-time.After(100 * time.Millisecond):
				return
			}
		})
	})
}

func TestObjectLinksContext(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream()
		expectOk(t, err)

		root, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "ROOT"})
		expectOk(t, err)
		dir, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "DIR"})
		expectOk(t, err)

		info, err := root.PutString("A", "AAA")
		expectOk(t, err)
		_, err = root.AddLink("SAME", info)
		expectOk(t, err)
		info, err = dir.PutString("A", "BBB")
		expectOk(t, err)
		_, err = root.AddLink("CROSS", info)
		expectOk(t, err)

		for _, name := range []string{"A", "SAME", "CROSS"} {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				result, err := root.Get(name, nats.Context(ctx))
				expectOk(t, err)
				defer result.Close()

				cancel()
				var buf [1]byte
				n, err := result.Read(buf[:])
				expectErr(t, err, context.Canceled)
				if n != 0 {
					t.Fatalf("Read returned %d bytes after cancellation", n)
				}
			})
		}
	})
}

func TestObjectLinksShowDeleted(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream()
		expectOk(t, err)
		root, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "ROOT"})
		expectOk(t, err)
		dir, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "DIR"})
		expectOk(t, err)

		info, err := root.PutString("A", "AAA")
		expectOk(t, err)
		_, err = root.AddLink("SAME", info)
		expectOk(t, err)
		info, err = dir.PutString("A", "BBB")
		expectOk(t, err)
		_, err = root.AddLink("CROSS", info)
		expectOk(t, err)
		expectOk(t, root.Delete("A"))
		expectOk(t, dir.Delete("A"))

		for _, name := range []string{"A", "SAME", "CROSS"} {
			t.Run(name, func(t *testing.T) {
				_, err := root.Get(name)
				expectErr(t, err, nats.ErrObjectNotFound)

				result, err := root.Get(name, nats.GetObjectShowDeleted())
				expectOk(t, err)
				defer result.Close()
				info, err := result.Info()
				expectOk(t, err)
				if !info.Deleted {
					t.Fatal("Expected the deleted target's metadata")
				}
				data, err := io.ReadAll(result)
				expectOk(t, err)
				if len(data) != 0 {
					t.Fatalf("Expected an empty deleted object, got %q", data)
				}
			})
		}
	})
}

func TestObjectLinks(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		root, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "ROOT"})
		expectOk(t, err)

		_, err = root.PutString("A", "AAA")
		expectOk(t, err)
		_, err = root.PutString("B", "BBB")
		expectOk(t, err)

		infoA, err := root.GetInfo("A")
		expectOk(t, err)

		// Link to individual object.
		infoLA, err := root.AddLink("LA", infoA)
		expectOk(t, err)
		expectLinkIsCorrect(t, infoA, infoLA)

		// link to a link
		_, err = root.AddLink("LALA", infoLA)
		expectErr(t, err, nats.ErrNoLinkToLink)

		dir, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "DIR"})
		expectOk(t, err)

		_, err = dir.PutString("DIR/A", "DIR-AAA")
		expectOk(t, err)
		_, err = dir.PutString("DIR/B", "DIR-BBB")
		expectOk(t, err)

		infoB, err := dir.GetInfo("DIR/B")
		expectOk(t, err)

		infoLB, err := root.AddLink("DBL", infoB)
		expectOk(t, err)
		expectLinkIsCorrect(t, infoB, infoLB)

		// Now add whole other store as a link, like a directory.
		infoBucketLink, err := root.AddBucketLink("dir", dir)
		expectOk(t, err)

		_, err = root.Get(infoBucketLink.Name)
		expectErr(t, err, nats.ErrCantGetBucket)

		expectLinkPartsAreCorrect(t, infoBucketLink, "DIR", "")

		// Try to get a linked object, same bucket
		getLA, err := root.GetString("LA")
		expectOk(t, err)

		if getLA != "AAA" {
			t.Fatalf("Expected %q but got %q", "AAA", getLA)
		}

		// Try to get a linked object, cross bucket
		getDbl, err := root.GetString("DBL")
		expectOk(t, err)

		if getDbl != "DIR-BBB" {
			t.Fatalf("Expected %q but got %q", "DIR-BBB", getDbl)
		}

		// change a link
		infoB, err = root.GetInfo("B")
		expectOk(t, err)

		infoLA, err = root.GetInfo("LA")
		expectOk(t, err)
		expectLinkIsCorrect(t, infoA, infoLA)

		infoLA, err = root.AddLink("LA", infoB)
		expectOk(t, err)
		expectLinkIsCorrect(t, infoB, infoLA)

		// change a bucket link
		infoBucketLink, err = root.GetInfo("dir")
		expectOk(t, err)
		expectLinkPartsAreCorrect(t, infoBucketLink, "DIR", "")

		infoBucketLink, err = root.AddBucketLink("dir", root)
		expectOk(t, err)
		expectLinkPartsAreCorrect(t, infoBucketLink, "ROOT", "")

		// Check simple errors.
		_, err = root.AddLink("", infoB)
		expectErr(t, err, nats.ErrNameRequired)

		// A is already an object
		_, err = root.AddLink("A", infoB)
		expectErr(t, err, nats.ErrObjectAlreadyExists)

		_, err = root.AddLink("Nil Object", nil)
		expectErr(t, err, nats.ErrObjectRequired)

		infoB.Name = ""
		_, err = root.AddLink("Empty Info Name", infoB)
		expectErr(t, err, nats.ErrObjectRequired)

		// Check Error Link to a Link
		_, err = root.AddLink("Link To Link", infoLB)
		expectErr(t, err, nats.ErrNoLinkToLink)

		// Check Errors on bucket linking
		_, err = root.AddBucketLink("", root)
		expectErr(t, err, nats.ErrNameRequired)

		_, err = root.AddBucketLink("Nil Bucket", nil)
		expectErr(t, err, nats.ErrBucketRequired)

		err = root.Delete("A")
		expectOk(t, err)

		_, err = root.AddLink("ToDeletedStale", infoA)
		expectOk(t, err) // TODO deal with this in the code somehow

		infoA, err = root.GetInfo("A", nats.GetObjectInfoShowDeleted())
		expectOk(t, err)

		_, err = root.AddLink("ToDeletedFresh", infoA)
		expectErr(t, err, nats.ErrNoLinkToDeleted)
	})
}

func TestObjectLinksOverDeletedObject(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		root, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "ROOT"})
		expectOk(t, err)

		_, err = root.PutString("A", "AAA")
		expectOk(t, err)
		_, err = root.PutString("B", "BBB")
		expectOk(t, err)
		infoC, err := root.PutString("C", "CCC")
		expectOk(t, err)
		infoD, err := root.PutString("D", "DDD")
		expectOk(t, err)

		// The stale info of a deleted object cannot make a link to itself.
		expectOk(t, root.Delete("D"))
		_, err = root.AddLink("D", infoD)
		expectErr(t, err, nats.ErrNoLinkToDeleted)

		// The name of a deleted object can be reused for a link.
		expectOk(t, root.Delete("A"))
		_, err = root.AddLink("A", infoC)
		expectOk(t, err)
		data, err := root.GetString("A")
		expectOk(t, err)
		if data != "CCC" {
			t.Fatalf("Expected %q, got %q", "CCC", data)
		}

		// Same for a bucket link.
		expectOk(t, root.Delete("B"))
		info, err := root.AddBucketLink("B", root)
		expectOk(t, err)
		if info.Opts == nil || info.Opts.Link == nil || info.Opts.Link.Bucket != "ROOT" {
			t.Fatalf("Bucket link info not what was expected: %+v", info)
		}
	})
}

func expectLinkIsCorrect(t *testing.T, originalObject *nats.ObjectInfo, linkObject *nats.ObjectInfo) {
	if linkObject.Opts.Link == nil || !expectLinkPartsAreCorrect(t, linkObject, originalObject.Bucket, originalObject.Name) {
		t.Fatalf("Link info not what was expected:\nActual: %+v\nTarget: %+v", linkObject, originalObject)
	}
}

func expectLinkPartsAreCorrect(t *testing.T, linkObject *nats.ObjectInfo, bucket, name string) bool {
	return linkObject.Opts.Link.Bucket == bucket &&
		linkObject.Opts.Link.Name == name &&
		!linkObject.ModTime.IsZero() &&
		linkObject.NUID != ""
}

// Right now no history, just make sure we are cleaning up after ourselves.
func TestObjectHistory(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		info, err := obs.PutBytes("A", bytes.Repeat([]byte("A"), 10))
		expectOk(t, err)

		if info.Size != 10 {
			t.Fatalf("Invalid first put when testing history %+v", info)
		}

		info, err = obs.PutBytes("A", bytes.Repeat([]byte("a"), 20))
		expectOk(t, err)

		if info.Size != 20 {
			t.Fatalf("Invalid second put when testing history %+v", info)
		}

		// Should only be 1 copy of 'A', so 1 data and 1 meta since history was not selected.
		si, err := js.StreamInfo("OBJ_OBJS")
		expectOk(t, err)

		if si.State.Msgs != 2 {
			t.Fatalf("Expected 2 msgs (1 data 1 meta) but got %d", si.State.Msgs)
		}
	})
}

func TestObjectList(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		root, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "ROOT"})
		expectOk(t, err)

		_, err = root.List()
		expectErr(t, err, nats.ErrNoObjectsFound)

		put := func(name, value string) {
			_, err = root.PutString(name, value)
			expectOk(t, err)
		}

		put("A", "AAA")
		put("B", "BBB")
		put("C", "CCC")
		put("B", "bbb")

		// Self link
		info, err := root.GetInfo("B")
		expectOk(t, err)
		_, err = root.AddLink("b", info)
		expectOk(t, err)

		put("D", "DDD")
		err = root.Delete("D")
		expectOk(t, err)

		t.Run("without deleted objects", func(t *testing.T) {
			lch, err := root.List()
			expectOk(t, err)

			omap := make(map[string]struct{})
			for _, info := range lch {
				if _, ok := omap[info.Name]; ok {
					t.Fatalf("Already saw %q", info.Name)
				}
				omap[info.Name] = struct{}{}
			}
			if len(omap) != 4 {
				t.Fatalf("Expected 4 total objects, got %d", len(omap))
			}
			expected := map[string]struct{}{
				"A": struct{}{},
				"B": struct{}{},
				"C": struct{}{},
				"b": struct{}{},
			}
			if !reflect.DeepEqual(omap, expected) {
				t.Fatalf("Expected %+v but got %+v", expected, omap)
			}
		})

		t.Run("with deleted objects", func(t *testing.T) {
			lch, err := root.List(nats.ListObjectsShowDeleted())
			expectOk(t, err)

			res := make([]string, 0)
			for _, info := range lch {
				res = append(res, info.Name)
			}
			if len(res) != 5 {
				t.Fatalf("Expected 5 total objects, got %d", len(res))
			}
			expected := []string{"A", "C", "B", "b", "D"}

			if !reflect.DeepEqual(res, expected) {
				t.Fatalf("Expected %+v but got %+v", expected, res)
			}
		})

		t.Run("with context", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			lch, err := root.List(nats.Context(ctx))
			expectOk(t, err)

			omap := make(map[string]struct{})
			for _, info := range lch {
				if _, ok := omap[info.Name]; ok {
					t.Fatalf("Already saw %q", info.Name)
				}
				omap[info.Name] = struct{}{}
			}
			if len(omap) != 4 {
				t.Fatalf("Expected 4 total objects, got %d", len(omap))
			}
			expected := map[string]struct{}{
				"A": {},
				"B": {},
				"C": {},
				"b": {},
			}
			if !reflect.DeepEqual(omap, expected) {
				t.Fatalf("Expected %+v but got %+v", expected, omap)
			}
		})
	})
}

func TestObjectMaxBytes(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS", MaxBytes: 1024})
		expectOk(t, err)

		status, err := obs.Status()
		expectOk(t, err)
		bs := status.(*nats.ObjectBucketStatus)
		info := bs.StreamInfo()
		if info.Config.MaxBytes != 1024 {
			t.Fatalf("invalid object stream MaxSize %+v", info.Config.MaxBytes)
		}
	})
}

func TestObjectPutRefusedLastChunkKeepsPreviousVersion(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS", MaxBytes: 1 << 20})
		expectOk(t, err)

		first := bytes.Repeat([]byte("1"), 300<<10)
		firstInfo, err := obs.PutBytes("A", first)
		expectOk(t, err)

		// 6 chunks: the first 5 fit into MaxBytes, the last one is refused.
		_, err = obs.PutBytes("A", bytes.Repeat([]byte("2"), 768<<10))
		if err == nil {
			t.Fatalf("Expected an error when the last chunk is refused")
		}

		info, err := obs.GetInfo("A")
		expectOk(t, err)
		if info.NUID != firstInfo.NUID {
			t.Fatalf("Expected the previous version %q to stay; got %q", firstInfo.NUID, info.NUID)
		}
		data, err := obs.GetBytes("A")
		expectOk(t, err)
		if !bytes.Equal(data, first) {
			t.Fatalf("Expected the previous version's data")
		}
	})
}

func TestListObjectStores(t *testing.T) {
	tests := []struct {
		name       string
		bucketsNum int
	}{
		{
			name:       "single page",
			bucketsNum: 5,
		},
		{
			name:       "multi page",
			bucketsNum: 1025,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn) {
				js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
				expectOk(t, err)

				// create stream without the chunk subject, but with OBJ_ prefix
				_, err = js.AddStream(&nats.StreamConfig{Name: "OBJ_FOO", Subjects: []string{"FOO.*"}})
				expectOk(t, err)
				// create stream with chunk subject, but without "OBJ_" prefix
				_, err = js.AddStream(&nats.StreamConfig{Name: "FOO", Subjects: []string{"$O.ABC.C.>"}})
				expectOk(t, err)
				for i := 0; i < test.bucketsNum; i++ {
					_, err = js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: fmt.Sprintf("OBJS_%d", i), MaxBytes: 1024})
					expectOk(t, err)
				}
				names := make([]string, 0)
				for name := range js.ObjectStoreNames() {
					names = append(names, name)
				}
				if len(names) != test.bucketsNum {
					t.Fatalf("Invalid number of stream names; want: %d; got: %d", test.bucketsNum, len(names))
				}
				infos := make([]nats.ObjectStoreStatus, 0)
				for info := range js.ObjectStores() {
					infos = append(infos, info)
				}
				if len(infos) != test.bucketsNum {
					t.Fatalf("Invalid number of streams; want: %d; got: %d", test.bucketsNum, len(infos))
				}
			})
		})
	}
}

func TestListObjectStoresKeepsJetStreamContext(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream()
		expectOk(t, err)

		_, err = js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)
		_, err = js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "KVS"})
		expectOk(t, err)

		// List object stores with a context that is done once listing ends.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		for range js.ObjectStoreNames(nats.Context(ctx)) {
		}
		for range js.ObjectStores(nats.Context(ctx)) {
		}
		cancel()

		// The context and subject filter used for listing object stores
		// must not leak into other listings on the same JetStreamContext.
		names := make([]string, 0)
		for name := range js.KeyValueStoreNames() {
			names = append(names, name)
		}
		if len(names) != 1 || names[0] != "KVS" {
			t.Fatalf("Expected key value store names [KVS]; got: %v", names)
		}
		infos := make([]nats.KeyValueStatus, 0)
		for info := range js.KeyValueStores() {
			infos = append(infos, info)
		}
		if len(infos) != 1 || infos[0].Bucket() != "KVS" {
			t.Fatalf("Expected 1 key value store; got: %d", len(infos))
		}
		objNames := make([]string, 0)
		for name := range js.ObjectStoreNames() {
			objNames = append(objNames, name)
		}
		if len(objNames) != 1 {
			t.Fatalf("Expected 1 object store name; got: %v", objNames)
		}
	})
}

func TestGetObjectDigestValue(t *testing.T) {
	tests := []struct {
		inputFile string
		expected  string
	}{
		{
			inputFile: "digester_test_bytes_000100.txt",
			expected:  "SHA-256=IdgP4UYMGt47rgecOqFoLrd24AXukHf5-SVzqQ5Psg8=",
		},
		{
			inputFile: "digester_test_bytes_001000.txt",
			expected:  "SHA-256=DZj4RnBpuEukzFIY0ueZ-xjnHY4Rt9XWn4Dh8nkNfnI=",
		},
		{
			inputFile: "digester_test_bytes_010000.txt",
			expected:  "SHA-256=RgaJ-VSJtjNvgXcujCKIvaheiX_6GRCcfdRYnAcVy38=",
		},
		{
			inputFile: "digester_test_bytes_100000.txt",
			expected:  "SHA-256=yan7pwBVnC1yORqqgBfd64_qAw6q9fNA60_KRiMMooE=",
		},
	}

	for _, test := range tests {
		t.Run(test.inputFile, func(t *testing.T) {
			data, err := os.ReadFile(fmt.Sprintf("./testdata/%s", test.inputFile))
			expectOk(t, err)
			h := sha256.New()
			h.Write(data)
			if res := nats.GetObjectDigestValue(h); res != test.expected {
				t.Fatalf("Invalid digest; want: %s; got: %s", test.expected, res)
			}
		})
	}
}

func TestDecodeObjectDigest(t *testing.T) {
	tests := []struct {
		inputDigest  string
		expectedFile string
		withError    error
	}{
		{
			expectedFile: "digester_test_bytes_000100.txt",
			inputDigest:  "SHA-256=IdgP4UYMGt47rgecOqFoLrd24AXukHf5-SVzqQ5Psg8=",
		},
		{
			expectedFile: "digester_test_bytes_001000.txt",
			inputDigest:  "SHA-256=DZj4RnBpuEukzFIY0ueZ-xjnHY4Rt9XWn4Dh8nkNfnI=",
		},
		{
			expectedFile: "digester_test_bytes_010000.txt",
			inputDigest:  "SHA-256=RgaJ-VSJtjNvgXcujCKIvaheiX_6GRCcfdRYnAcVy38=",
		},
		{
			expectedFile: "digester_test_bytes_100000.txt",
			inputDigest:  "SHA-256=yan7pwBVnC1yORqqgBfd64_qAw6q9fNA60_KRiMMooE=",
		},
	}

	for _, test := range tests {
		t.Run(test.expectedFile, func(t *testing.T) {
			expected, err := os.ReadFile(fmt.Sprintf("./testdata/%s", test.expectedFile))
			h := sha256.New()
			h.Write(expected)
			expected = h.Sum(nil)
			expectOk(t, err)
			res, err := nats.DecodeObjectDigest(test.inputDigest)
			if test.withError != nil {
				expectErr(t, err, nats.ErrInvalidDigestFormat)
				return
			}
			expectOk(t, err)
			if !bytes.Equal(res[:], expected) {
				t.Fatalf("Invalid decoded value; want: %s; got: %s", expected, res)
			}
		})
	}
}

func TestObjectStoreGetObjectContextTimeout(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		blob := make([]byte, 1024)
		_, err = rand.Read(blob)
		expectOk(t, err)

		_, err = obs.PutBytes("blob", blob)
		expectOk(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		r, err := obs.Get("blob", nats.Context(ctx))
		expectOk(t, err)
		time.Sleep(15 * time.Millisecond)
		var res []byte
		_, err = r.Read(res)
		expectErr(t, err, nats.ErrTimeout)
		r.Close()
	})
}

func TestObjectStoreGetInfoContext(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream()
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		_, err = obs.PutString("blob", "hello")
		expectOk(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if _, err := obs.GetInfo("blob", nats.Context(ctx)); !errors.Is(err, context.Canceled) {
			t.Fatalf("Expected context.Canceled from GetInfo, got %v", err)
		}
	})
}

func TestObjectStoreCompression(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obj, err := js.CreateObjectStore(&nats.ObjectStoreConfig{
			Bucket:      "A",
			Compression: true,
		})
		if err != nil {
			t.Fatalf("Error creating object store: %v", err)
		}

		status, err := obj.Status()
		if err != nil {
			t.Fatalf("Error getting bucket status: %v", err)
		}

		if !status.IsCompressed() {
			t.Fatalf("Expected bucket to be compressed")
		}

		objStream, err := js.StreamInfo("OBJ_A")
		if err != nil {
			t.Fatalf("Error getting stream info: %v", err)
		}

		if objStream.Config.Compression != nats.S2Compression {
			t.Fatalf("Expected stream to be compressed with S2")
		}
	})
}

func TestObjectStoreMirror(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		bucketName := "test-bucket"

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: bucketName, Description: "testing"})
		expectOk(t, err)

		mirrorBucketName := "mirror-test-bucket"

		_, err = js.AddStream(&nats.StreamConfig{
			Name: fmt.Sprintf("OBJ_%s", mirrorBucketName),
			Mirror: &nats.StreamSource{
				Name: fmt.Sprintf("OBJ_%s", bucketName),
				SubjectTransforms: []nats.SubjectTransformConfig{
					{
						Source:      fmt.Sprintf("$O.%s.>", bucketName),
						Destination: fmt.Sprintf("$O.%s.>", mirrorBucketName),
					},
				},
			},
			AllowRollup: true, // meta messages are always rollups
		})
		if err != nil {
			t.Fatalf("Error creating object store bucket mirror: %v", err)
		}

		_, err = obs.PutString("A", "abc")
		expectOk(t, err)

		mirrorObs, err := js.ObjectStore(mirrorBucketName)
		expectOk(t, err)

		// Make sure we sync.
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			mirrorValue, err := mirrorObs.GetString("A")
			if err != nil {
				return err
			}
			if mirrorValue != "abc" {
				t.Fatalf("Expected mirrored object store value to be the same as original")
			}
			return nil
		})

		watcher, err := mirrorObs.Watch()
		if err != nil {
			t.Fatalf("Error creating watcher: %v", err)
		}
		defer watcher.Stop()

		// expect to get one value and nil
		for {
			select {
			case info := <-watcher.Updates():
				if info == nil {
					return
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("Expected to receive an update")
			}
		}
	})
}

// TestObjectCloseUnblocksRead is a regression test for
// https://github.com/nats-io/nats.go/issues/2273: objResult.Read used to
// hold o.Lock() across the blocking net.Conn.Read, so a concurrent
// objResult.Close() deadlocked on the same mutex instead of canceling
// the read. Purging the object's chunks leaves Get with nothing to
// deliver, so Read blocks waiting for chunk data that never arrives;
// Close must then return promptly and the blocked Read must fail.
func TestObjectCloseUnblocksRead(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		_, err = obs.PutString("A", "abc")
		expectOk(t, err)

		// Purge the object's chunks, so Get has nothing to deliver and
		// Read blocks waiting for chunk data that will never arrive.
		expectOk(t, js.PurgeStream("OBJ_OBJS", &nats.StreamPurgeRequest{Subject: "$O.OBJS.C.>"}))

		res, err := obs.Get("A")
		expectOk(t, err)
		expectOk(t, res.Error())

		readDone := make(chan error, 1)
		go func() {
			_, err := res.Read(make([]byte, 64))
			readDone <- err
		}()
		// Give Read a chance to block inside the underlying conn read.
		time.Sleep(200 * time.Millisecond)

		start := time.Now()
		closeDone := make(chan error, 1)
		go func() { closeDone <- res.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close() returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Close() blocked for %v while Read() was in progress", time.Since(start))
		}
		t.Logf("Close() returned after %v", time.Since(start))

		select {
		case err := <-readDone:
			if err == nil {
				t.Fatal("expected Read() to fail after Close(), got nil error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Read() did not return after Close()")
		}
	})
}

func TestObjectReadTimeoutReturnsErrTimeout(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(50 * time.Millisecond))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS_TIMEOUT"})
		expectOk(t, err)

		_, err = obs.PutString("A", "abc")
		expectOk(t, err)

		expectOk(t, js.PurgeStream("OBJ_OBJS_TIMEOUT", &nats.StreamPurgeRequest{Subject: "$O.OBJS_TIMEOUT.C.>"}))

		_, gerr := obs.GetBytes("A")
		if !errors.Is(gerr, nats.ErrTimeout) {
			t.Fatalf("expected nats.ErrTimeout without context, got %v (%T)", gerr, gerr)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, gerr = obs.GetBytes("A", nats.Context(ctx))
		if !errors.Is(gerr, nats.ErrTimeout) {
			t.Fatalf("expected nats.ErrTimeout with deadline-free context after MaxWait, got %v (%T)", gerr, gerr)
		}

		res, err := obs.Get("A", nats.Context(ctx))
		expectOk(t, err)
		defer res.Close()

		cancel()
		_, err = res.Read(make([]byte, 64))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after cancel, got %v", err)
		}

		for i := 0; i < 10; i++ {
			dctx, dcancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			_, gerr := obs.GetBytes("A", nats.Context(dctx))
			dcancel()
			if !errors.Is(gerr, nats.ErrTimeout) {
				t.Fatalf("iteration %d: expected nats.ErrTimeout, got %v (%T)", i, gerr, gerr)
			}
		}
	})
}

// TestObjectGetFailsWhenChunksPurged is a regression test for
// https://github.com/nats-io/nats.go/issues/2291: a Put or Delete of the
// same name purges the chunks a Get in progress is reading. The read used
// to wait for the purged chunks until it timed out; it must now fail
// promptly with ErrObjectChanged.
func TestObjectGetFailsWhenChunksPurged(t *testing.T) {
	tests := []struct {
		name    string
		withCtx bool
		change  func(obs nats.ObjectStore) error
	}{
		{
			name:    "put",
			withCtx: true,
			change: func(obs nats.ObjectStore) error {
				_, err := obs.PutBytes("A", bytes.Repeat([]byte("2"), 16<<20))
				return err
			},
		},
		{
			name:    "delete",
			withCtx: true,
			change:  func(obs nats.ObjectStore) error { return obs.Delete("A") },
		},
		{
			name: "put without context",
			change: func(obs nats.ObjectStore) error {
				_, err := obs.PutBytes("A", bytes.Repeat([]byte("2"), 16<<20))
				return err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn) {
				js, err := nc.JetStream(nats.MaxWait(20 * time.Second))
				expectOk(t, err)

				obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
				expectOk(t, err)

				_, err = obs.PutBytes("A", bytes.Repeat([]byte("1"), 16<<20))
				expectOk(t, err)

				var opts []nats.GetObjectOpt
				if test.withCtx {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					opts = append(opts, nats.Context(ctx))
				}
				res, err := obs.Get("A", opts...)
				expectOk(t, err)
				defer res.Close()

				// Start reading so the consumer is delivering chunks.
				_, err = io.ReadFull(res, make([]byte, 128<<10))
				expectOk(t, err)

				expectOk(t, test.change(obs))

				start := time.Now()
				_, err = io.ReadAll(res)
				elapsed := time.Since(start)
				expectErr(t, err, nats.ErrObjectChanged)
				if elapsed > 10*time.Second {
					t.Fatalf("Read failed after %v, expected it to fail promptly", elapsed)
				}
			})
		})
	}
}

func TestObjectGetSlowReader(t *testing.T) {
	// The reader pauses longer than the idle heartbeat while the server
	// waits on flow control (16 MiB), or after it sent the whole object (512 KiB).
	for _, size := range []int{16 << 20, 512 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			withJSServer(t, func(t *testing.T, nc *nats.Conn) {
				js, err := nc.JetStream(nats.MaxWait(20 * time.Second))
				expectOk(t, err)

				obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
				expectOk(t, err)

				blob := bytes.Repeat([]byte("1"), size)
				_, err = obs.PutBytes("A", blob)
				expectOk(t, err)

				res, err := obs.Get("A")
				expectOk(t, err)
				defer res.Close()

				head := make([]byte, 128<<10)
				_, err = io.ReadFull(res, head)
				expectOk(t, err)

				time.Sleep(6 * time.Second)

				rest, err := io.ReadAll(res)
				expectOk(t, err)
				if got := len(head) + len(rest); got != len(blob) {
					t.Fatalf("Expected %d bytes, got %d", len(blob), got)
				}
			})
		})
	}
}

func TestObjectGetChunksMissing(t *testing.T) {
	withJSServer(t, func(t *testing.T, nc *nats.Conn) {
		js, err := nc.JetStream(nats.MaxWait(20 * time.Second))
		expectOk(t, err)

		obs, err := js.CreateObjectStore(&nats.ObjectStoreConfig{Bucket: "OBJS"})
		expectOk(t, err)

		_, err = obs.PutString("A", "abc")
		expectOk(t, err)

		expectOk(t, js.PurgeStream("OBJ_OBJS", &nats.StreamPurgeRequest{Subject: "$O.OBJS.C.>"}))

		res, err := obs.Get("A")
		expectOk(t, err)
		defer res.Close()

		start := time.Now()
		_, err = io.ReadAll(res)
		expectErr(t, err, nats.ErrObjectChanged)
		if elapsed := time.Since(start); elapsed > 10*time.Second {
			t.Fatalf("Read failed after %v, expected it to fail promptly", elapsed)
		}
	})
}
