package electric

import "testing"

func TestParseOffset(t *testing.T) {
	cases := []struct {
		raw  string
		kind string
		tx   int64
	}{
		{"-1", "start", -1},
		{"now", "now", 0},
		{"0_0", "pos", 0},
		{"15_0", "pos", 15},
		{"15_4", "pos", 15},
		{"3_inf", "pos", 3},
	}
	for _, tc := range cases {
		got, err := ParseOffset(tc.raw)
		if err != nil {
			t.Fatalf("%s: %v", tc.raw, err)
		}
		if got.Kind != tc.kind || got.Tx != tc.tx {
			t.Fatalf("%s: got %#v", tc.raw, got)
		}
	}
	for _, bad := range []string{"", "abc", "-2", "1_", "_1", "1_x", "-1_0"} {
		if _, err := ParseOffset(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestOffsetAfter(t *testing.T) {
	start, _ := ParseOffset("-1")
	if !start.After(1) {
		t.Fatal("start should include tx 1")
	}
	pos, _ := ParseOffset("5_0")
	if pos.After(5) {
		t.Fatal("consumed tx 5 should not be returned again")
	}
	if !pos.After(6) {
		t.Fatal("tx 6 is after 5_0")
	}
	now, _ := ParseOffset("now")
	if now.After(100) {
		t.Fatal("now skips historical rows")
	}
}
