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

package builtin

import (
	"errors"
	"math"
	"strconv"
	"testing"
)

func TestDefaultEncoderDecodeInt32Range(t *testing.T) {
	de := &DefaultEncoder{}

	for _, input := range []string{"2147483648", "-2147483649"} {
		t.Run(input, func(t *testing.T) {
			var got int32 = 42
			err := de.Decode("test", []byte(input), &got)
			if !errors.Is(err, strconv.ErrRange) {
				t.Fatalf("Decode(%q): got value=%d err=%v; want strconv.ErrRange", input, got, err)
			}
			if got != 42 {
				t.Fatalf("destination modified on error: %d", got)
			}
		})
	}

	for _, input := range []string{"2147483647", "-2147483648", "0"} {
		var got int32
		if err := de.Decode("test", []byte(input), &got); err != nil {
			t.Fatal(err)
		}
		if strconv.FormatInt(int64(got), 10) != input {
			t.Fatalf("input=%s got=%d", input, got)
		}
	}
}

func TestDefaultEncoderDecodeIntRange(t *testing.T) {
	de := &DefaultEncoder{}

	// One past the platform int range, so this covers 32-bit builds too.
	tooBig := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
	got := 42
	err := de.Decode("test", []byte(tooBig), &got)
	if !errors.Is(err, strconv.ErrRange) {
		t.Fatalf("Decode(%q): got value=%d err=%v; want strconv.ErrRange", tooBig, got, err)
	}
	if got != 42 {
		t.Fatalf("destination modified on error: %d", got)
	}

	maxInt := strconv.Itoa(math.MaxInt)
	if err := de.Decode("test", []byte(maxInt), &got); err != nil {
		t.Fatal(err)
	}
	if got != math.MaxInt {
		t.Fatalf("input=%s got=%d", maxInt, got)
	}
}
