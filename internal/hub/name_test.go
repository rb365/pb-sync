package hub

import "testing"

func TestCleanDocName(t *testing.T) {
	ok := []string{"chat/general", "wiki/Welcome-page", "a", "room_1"}
	for _, name := range ok {
		got, err := cleanDocName(name)
		if err != nil || got != name {
			t.Fatalf("%q -> %q %v", name, got, err)
		}
	}
	bad := []string{"", "../x", "a/../b", "a//b", "has space", "semi;colon", "..", "a/./b", "white\nspace"}
	for _, name := range bad {
		if _, err := cleanDocName(name); err == nil {
			t.Fatalf("accepted %q", name)
		}
	}
	doc, err := documentFromAddress("wiki/home\x00session")
	if err != nil || doc != "wiki/home" {
		t.Fatalf("address %q %v", doc, err)
	}
}
