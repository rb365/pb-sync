package ddp

import (
	"reflect"
	"testing"
)

func TestDiffFieldsPartial(t *testing.T) {
	changed, cleared := diffFields(
		map[string]any{"body": "a", "author": "Mara", "extra": "x"},
		map[string]any{"body": "b", "author": "Mara"},
	)
	if !reflect.DeepEqual(changed, map[string]any{"body": "b"}) {
		t.Fatalf("changed %#v", changed)
	}
	if !reflect.DeepEqual(cleared, []string{"extra"}) {
		t.Fatalf("cleared %#v", cleared)
	}
	changed, cleared = diffFields(
		map[string]any{"body": "b"},
		map[string]any{"body": "b"},
	)
	if len(changed) != 0 || len(cleared) != 0 {
		t.Fatalf("expected no diff, got %#v %#v", changed, cleared)
	}
}

func TestDiffOrderedAppend(t *testing.T) {
	msgs, ids, _ := diffOrdered("rooms", nil, nil, []string{"a", "b"}, map[string]map[string]any{
		"a": {"n": "1"},
		"b": {"n": "2"},
	})
	if !reflect.DeepEqual(ids, []string{"a", "b"}) {
		t.Fatalf("ids %#v", ids)
	}
	if len(msgs) != 2 || msgs[0]["msg"] != "addedBefore" || msgs[1]["msg"] != "addedBefore" {
		t.Fatalf("msgs %#v", msgs)
	}
	if msgs[0]["id"] != "a" || msgs[0]["before"] != nil {
		t.Fatalf("first %#v", msgs[0])
	}
	if msgs[1]["id"] != "b" || msgs[1]["before"] != nil {
		t.Fatalf("second %#v", msgs[1])
	}
}

func TestDiffOrderedInsertMiddle(t *testing.T) {
	prev := map[string]map[string]any{"a": {"n": "1"}, "c": {"n": "3"}}
	next := map[string]map[string]any{"a": {"n": "1"}, "b": {"n": "2"}, "c": {"n": "3"}}
	msgs, ids, _ := diffOrdered("rooms", []string{"a", "c"}, prev, []string{"a", "b", "c"}, next)
	if !reflect.DeepEqual(ids, []string{"a", "b", "c"}) {
		t.Fatalf("ids %#v", ids)
	}
	if len(msgs) != 1 {
		t.Fatalf("msgs %#v", msgs)
	}
	if msgs[0]["msg"] != "addedBefore" || msgs[0]["id"] != "b" || msgs[0]["before"] != "c" {
		t.Fatalf("msg %#v", msgs[0])
	}
}

func TestDiffOrderedMoveAndChange(t *testing.T) {
	prev := map[string]map[string]any{
		"a": {"n": "1"},
		"b": {"n": "2"},
		"c": {"n": "3"},
	}
	next := map[string]map[string]any{
		"c": {"n": "9"},
		"a": {"n": "1"},
		"b": {"n": "2"},
	}
	msgs, ids, _ := diffOrdered("rooms", []string{"a", "b", "c"}, prev, []string{"c", "a", "b"}, next)
	if !reflect.DeepEqual(ids, []string{"c", "a", "b"}) {
		t.Fatalf("ids %#v", ids)
	}
	if len(msgs) != 2 {
		t.Fatalf("msgs %#v", msgs)
	}
	if msgs[0]["msg"] != "changed" || msgs[0]["id"] != "c" {
		t.Fatalf("changed %#v", msgs[0])
	}
	fields := msgs[0]["fields"].(map[string]any)
	if fields["n"] != "9" {
		t.Fatalf("fields %#v", fields)
	}
	if msgs[1]["msg"] != "movedBefore" || msgs[1]["id"] != "c" || msgs[1]["before"] != "a" {
		t.Fatalf("moved %#v", msgs[1])
	}
}

func TestDiffOrderedRemove(t *testing.T) {
	prev := map[string]map[string]any{"a": {"n": "1"}, "b": {"n": "2"}}
	msgs, ids, _ := diffOrdered("rooms", []string{"a", "b"}, prev, []string{"a"}, map[string]map[string]any{
		"a": {"n": "1"},
	})
	if !reflect.DeepEqual(ids, []string{"a"}) {
		t.Fatalf("ids %#v", ids)
	}
	if len(msgs) != 1 || msgs[0]["msg"] != "removed" || msgs[0]["id"] != "b" {
		t.Fatalf("msgs %#v", msgs)
	}
}
