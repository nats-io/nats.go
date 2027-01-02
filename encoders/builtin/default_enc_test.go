package builtin

import "testing"

func TestDefaultEncoderDecodeUnsupportedTypes(t *testing.T) {
	enc := &DefaultEncoder{}
	var unsupported struct{}

	cases := []struct {
		name string
		dst  any
	}{
		{name: "nil", dst: nil},
		{name: "non-pointer int", dst: 42},
		{name: "non-pointer struct", dst: unsupported},
		{name: "pointer to unsupported struct", dst: &unsupported},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := enc.Decode("test.subject", []byte("payload"), tc.dst); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
