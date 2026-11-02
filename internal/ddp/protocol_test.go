package ddp

import "testing"

func TestNegotiate(t *testing.T) {
	ok, suggest := Negotiate("1", []string{"1", "pre2", "pre1"})
	if !ok || suggest != "" {
		t.Fatalf("version 1 should be accepted, ok=%v suggest=%q", ok, suggest)
	}
	ok, suggest = Negotiate("pre2", []string{"1", "pre2", "pre1"})
	if ok || suggest != "1" {
		t.Fatalf("preferred version must win, ok=%v suggest=%q", ok, suggest)
	}
	ok, suggest = Negotiate("pre1", []string{"pre1"})
	if ok || suggest != "1" {
		t.Fatalf("unsupported client, ok=%v suggest=%q", ok, suggest)
	}
	ok, suggest = Negotiate("1", nil)
	if !ok {
		t.Fatalf("bare version 1 should be accepted, suggest=%q", suggest)
	}
}
