// Copyright 2027 The NATS Authors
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

import "testing"

func TestJsonEncoderDecodeString(t *testing.T) {
	je := &JsonEncoder{}

	tests := []struct {
		name string
		data []byte
		want string
	}{
		{name: "single quote does not panic", data: []byte(`"`), want: `"`},
		{name: "empty quoted string", data: []byte(`""`), want: ""},
		{name: "quoted string", data: []byte(`"hello"`), want: "hello"},
		{name: "unquoted string", data: []byte(`plain`), want: "plain"},
		{name: "empty payload", data: nil, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got string
			if err := je.Decode("test", tt.data, &got); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}
