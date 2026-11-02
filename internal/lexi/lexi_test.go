package lexi

import "testing"

func TestEncode(t *testing.T) {
	cases := []struct {
		v    Version
		want string
	}{
		{0, "00"},
		{1, "01"},
		{10, "0a"},
		{35, "0z"},
		{36, "110"},
		{37, "111"},
		{1295, "1zz"},
		{1296, "2100"},
	}
	for _, tc := range cases {
		got, err := Encode(tc.v)
		if err != nil {
			t.Fatalf("Encode(%d): %v", tc.v, err)
		}
		if got != tc.want {
			t.Fatalf("Encode(%d) = %q, want %q", tc.v, got, tc.want)
		}
		back, err := Decode(got)
		if err != nil {
			t.Fatalf("Decode(%q): %v", got, err)
		}
		if back != tc.v {
			t.Fatalf("Decode(%q) = %d, want %d", got, back, tc.v)
		}
	}
}

func TestDecodeRejects(t *testing.T) {
	for _, s := range []string{"", "0", "01x", "20", "1100", "A1"} {
		if _, err := Decode(s); err == nil {
			t.Fatalf("Decode(%q) succeeded", s)
		}
	}
}

func TestOrder(t *testing.T) {
	// Lexicographic order matches numeric order, which is what the client relies on.
	var prev string
	for v := Version(0); v < 2000; v++ {
		s, err := Encode(v)
		if err != nil {
			t.Fatal(err)
		}
		if prev != "" && prev >= s {
			t.Fatalf("order broke at %d: %q >= %q", v, prev, s)
		}
		prev = s
	}
}
